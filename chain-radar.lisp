;;;; chain-radar.lisp -- a self-contained Solana mainnet "log radar".
;;;;
;;;;   WebSocket (RFC 6455) -> logsSubscribe(USDC mentions, "confirmed")
;;;;   -> classify infantry / armor / air -> Server-Sent Events on :8080
;;;;
;;;; No Quicklisp, no ASDF: SBCL + sb-bsd-sockets + an `openssl s_client'
;;;; child process that carries the TLS.  Load and go:
;;;;
;;;;   (load "chain-radar.lisp")
;;;;   (chain-radar:start-all 8080)
;;;;   ;; then:  curl -N http://127.0.0.1:8080/events
;;;;
;;;;   (chain-radar:stop-all)
;;;;
;;;;   curl -s  localhost:8080/status   ; counters, as JSON
;;;;   curl -N  localhost:8080/events   ; the stream: data: {...} per event
;;;;   open     http://127.0.0.1:8080/  ; same stream, live in a browser
;;;;
;;;;   Wire format, one event per line:
;;;;     data: {"sig":"<signature>","unit":"armor","depth":117,"blocked":false}
;;;;
;;;; Knobs: *endpoint* *mention* *commitment* *armor-depth* *ping-interval*
;;;; (seconds between keepalive pings) *read-timeout* (seconds of silence
;;;; before reconnecting) *max-backoff* *verbose*.
;;;;
;;;; Classification (see CLASSIFY):
;;;;   program error in the notification   -> "air"      blocked = T
;;;;   log depth (number of log lines) > 25-> "armor"    blocked = NIL
;;;;   everything else                     -> "infantry" blocked = NIL
;;;;
;;;; Resilience: every socket read/write is wrapped, JSON is parsed by a
;;;; recursive-descent parser that answers (values nil nil) instead of
;;;; signalling, the WebSocket client reconnects with exponential backoff,
;;;; pings when idle, and reconnects when the stream goes quiet.

(eval-when (:compile-toplevel :load-toplevel :execute)
  ;; sb-thread is part of the SBCL core; sb-bsd-sockets is a contrib.
  (handler-case (require :sb-bsd-sockets) (error () nil)))

(defpackage #:chain-radar
  (:use #:cl)
  (:nicknames #:radar)
  (:import-from #:sb-thread
                #:make-mutex #:with-mutex #:make-thread #:join-thread
                #:thread-name #:list-all-threads)
  (:export #:start-all #:stop-all #:running-p #:status
           #:classify #:event-json
           #:*endpoint* #:*mention* #:*commitment* #:*armor-depth* #:*port*
           #:*read-timeout* #:*ping-interval* #:*max-backoff* #:*verbose*))

(in-package #:chain-radar)

;;; Defined further down (the file reads top-down); declared here so the
;;; compiler stays quiet about the forward references.
(declaim (ftype function jp-value jp-array jp-object jp-string
                    jp-literal jp-number jp-hex4 jp-hex4-at
                    publish split-lines stop-all))

;;; ===================================================================
;;; 0. knobs
;;; ===================================================================

(defvar *endpoint* "wss://api.mainnet-beta.solana.com"
  "WebSocket RPC endpoint of the cluster.")

(defvar *mention* "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
  "Account whose log mentions we subscribe to (USDC mint).")

(defvar *commitment* "confirmed")

(defvar *armor-depth* 25
  "Logs deeper than this are armour: a big transaction.")

(defvar *ping-interval* 20
  "Seconds between WebSocket pings when the stream is idle.")

(defvar *read-timeout* 60
  "Seconds with no frame before we declare the socket dead and reconnect.")

(defvar *max-backoff* 30)
(defvar *verbose* t)
(defvar *port* 8080)

;;; ===================================================================
;;; 1. small utilities
;;; ===================================================================

(defvar *log-lock* (make-mutex :name "chain-radar/log"))

(defun hhmmss ()
  (multiple-value-bind (s m h) (decode-universal-time (get-universal-time))
    (format nil "~2,'0d:~2,'0d:~2,'0d" h m s)))

(defun log* (fmt &rest args)
  (when *verbose*
    (let ((line (handler-case (apply #'format nil fmt args)
                   (error () "<unprintable>"))))
      (with-mutex (*log-lock*)
        (ignore-errors
         (format *error-output* "[radar ~a] ~a~%" (hhmmss) line)
         (finish-output *error-output*))))))

(defun spawn (name function)
  "Start a thread that logs instead of dying: an unhandled condition in a
thread would otherwise take the whole image down with it."
  (make-thread (lambda ()
                 (handler-case (funcall function)
                   (error (e) (log* "thread ~a: ~a" name e))))
               :name name))

(defun utf8-encode (string)
  (sb-ext:string-to-octets string :external-format :utf-8))

(defun utf8-decode (octets)
  "Octets -> string; never signals, falls back to latin-1 on bad UTF-8."
  (let ((v (if (vectorp octets) (subseq octets 0 (length octets)) octets)))
    (handler-case (sb-ext:octets-to-string v :external-format :utf-8)
      (error () (map 'string #'code-char v)))))

(defun random-octets (n)
  (let ((v (make-array n :element-type '(unsigned-byte 8))))
    (dotimes (i n v) (setf (aref v i) (random 256)))))

(defmacro count* (var)
  "Lock-free bump of a global counter (see the FIXNUM declaim)."
  `(sb-ext:atomic-incf ,var))

;;; ---- base64 (only what a WebSocket handshake needs) ----------------

(defparameter +b64+
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/")

(defun base64-encode (octets)
  (let* ((n (length octets))
         (out (make-string (* 4 (ceiling n 3)) :initial-element #\=)))
    (loop for i from 0 below n by 3
          for o from 0 by 4
          for b0 = (aref octets i)
          for b1 = (if (< (1+ i) n) (aref octets (1+ i)) 0)
          for b2 = (if (< (+ i 2) n) (aref octets (+ i 2)) 0)
          do (setf (char out o)       (char +b64+ (ash b0 -2))
                   (char out (+ o 1)) (char +b64+ (logior (ash (logand b0 3) 4) (ash b1 -4)))
                   (char out (+ o 2)) (char +b64+ (logior (ash (logand b1 15) 2) (ash b2 -6)))
                   (char out (+ o 3)) (char +b64+ (logand b2 63))))
    out))

;;; ===================================================================
;;; 2. JSON: a tolerant reader and a minimal writer
;;; ===================================================================

(define-condition json-error (error)
  ((msg :initarg :msg :reader json-error-msg))
  (:report (lambda (c s) (format s "JSON error: ~a" (json-error-msg c)))))

(defstruct (jparser (:constructor make-jparser (string)))
  (string "" :read-only t)
  (pos 0 :type fixnum))

(declaim (inline jp-peek))
(defun jp-peek (p)
  (let ((s (jparser-string p)) (i (jparser-pos p)))
    (if (< i (length s)) (char s i) nil)))

(defun jp-bump (p) (incf (jparser-pos p)))

(defun jp-ws (p)
  (loop for c = (jp-peek p)
        while (and c (member c '(#\Space #\Tab #\Newline #\Return)))
        do (jp-bump p)))

(defun jp-expect (p char)
  (if (eql (jp-peek p) char)
      (jp-bump p)
      (error 'json-error :msg (format nil "expected ~s at ~d" char (jparser-pos p)))))

(defun jp-value (p)
  (jp-ws p)
  (let ((c (jp-peek p)))
    (case c
      (#\{ (jp-object p))
      (#\[ (jp-array p))
      (#\" (jp-string p))
      (#\t (jp-literal p "true" t))
      (#\f (jp-literal p "false" nil))
      (#\n (jp-literal p "null" :null))
      (t (if (and c (or (digit-char-p c) (member c '(#\- #\+ #\.))))
             (jp-number p)
             (error 'json-error :msg (format nil "unexpected ~s at ~d" c (jparser-pos p))))))))

(defun jp-literal (p text value)
  (let ((s (jparser-string p)) (i (jparser-pos p)) (n (length text)))
    (if (and (<= (+ i n) (length s)) (string= s text :start1 i :end1 (+ i n)))
        (progn (incf (jparser-pos p) n) value)
        (error 'json-error :msg (format nil "bad literal at ~d" i)))))

(defun jp-string (p)
  (jp-expect p #\")
  (let* ((out (make-string-output-stream)) (s (jparser-string p)) (n (length s)))
    (loop
      (let ((c (jp-peek p)))
        (cond ((null c) (error 'json-error :msg "unterminated string"))
              ((char= c #\") (jp-bump p) (return))
              ((char= c #\\)
               (jp-bump p)
               (let ((e (jp-peek p)))
                 (jp-bump p)
                 (case e
                   (#\" (write-char #\" out))
                   (#\\ (write-char #\\ out))
                   (#\/ (write-char #\/ out))
                   (#\b (write-char #\Backspace out))
                   (#\f (write-char #\Page out))
                   (#\n (write-char #\Newline out))
                   (#\r (write-char #\Return out))
                   (#\t (write-char #\Tab out))
                   (#\u (let ((code (jp-hex4 p)))
                          (if (and (<= #xD800 code #xDBFF)
                                   (let ((i (jparser-pos p)))
                                     (and (<= (+ i 6) n)
                                          (char= (char s i) #\\)
                                          (char= (char s (1+ i)) #\u)
                                          (let ((lo (jp-hex4-at s (+ i 2))))
                                            (when (<= #xDC00 lo #xDFFF)
                                              (incf (jparser-pos p) 6)
                                              (write-char (code-char (+ #x10000
                                                                        (ash (- code #xD800) 10)
                                                                        (- lo #xDC00)))
                                                          out)
                                              t)))))
                              t
                              (write-char (code-char code) out))))
                   (t (write-char (or e #\?) out)))))
              ((< (char-code c) #x20) (error 'json-error :msg "raw control char in string"))
              (t (jp-bump p) (write-char c out)))))
    (get-output-stream-string out)))

(defun jp-hex4-at (s i)
  (let ((v 0))
    (dotimes (k 4)
      (let ((c (and (< (+ i k) (length s)) (char s (+ i k)))))
        (setf v (logior (ash v 4) (or (digit-char-p c 16) (error 'json-error :msg "bad \\u"))))))
    v))

(defun jp-hex4 (p) (prog1 (jp-hex4-at (jparser-string p) (jparser-pos p)) (incf (jparser-pos p) 4)))

(defun jp-number (p)
  (let* ((s (jparser-string p))
         (start (jparser-pos p))
         (i start))
    (loop while (and (< i (length s))
                     (let ((c (char s i)))
                       (cond ((member c '(#\+ #\- #\. #\e #\E)) t)
                             ((digit-char-p c) t)
                             (t nil))))
          do (incf i))
    (when (= i start) (error 'json-error :msg "bad number"))
    (setf (jparser-pos p) i)
    (let ((tok (subseq s start i)))
      (handler-case
          (multiple-value-bind (v end) (read-from-string tok)
            (if (and (numberp v) (= end (length tok))) v
                (error 'json-error :msg "bad number")))
        (error () (error 'json-error :msg "bad number"))))))

(defun jp-array (p)
  (jp-expect p #\[)
  (jp-ws p)
  (let ((items '()))
    (if (eql (jp-peek p) #\])
        (progn (jp-bump p) (vector))
        (loop
          (push (jp-value p) items)
          (jp-ws p)
          (let ((c (jp-peek p)))
            (cond ((eql c #\,) (jp-bump p))
                  ((eql c #\]) (jp-bump p) (return))
                  (t (error 'json-error :msg (format nil "bad array at ~d" (jparser-pos p))))))))
    (coerce (nreverse items) 'vector)))

(defun jp-object (p)
  (jp-expect p #\{)
  (jp-ws p)
  (let ((h (make-hash-table :test 'equal)))
    (if (eql (jp-peek p) #\})
        (progn (jp-bump p) h)
        (loop
          (jp-ws p)
          (let ((k (jp-string p)))
            (jp-ws p)
            (jp-expect p #\:)
            (setf (gethash k h) (jp-value p)))
          (jp-ws p)
          (let ((c (jp-peek p)))
            (cond ((eql c #\,) (jp-bump p))
                  ((eql c #\}) (jp-bump p) (return))
                  (t (error 'json-error :msg (format nil "bad object at ~d" (jparser-pos p))))))))
    h))

(defun json-parse (string)
  "Parse STRING.  Returns (values value t) or (values nil nil). Never signals."
  (when (stringp string)
    (handler-case
        (let ((p (make-jparser string)))
          (jp-ws p)
          (let ((v (jp-value p)))
            (jp-ws p)
            (if (< (jparser-pos p) (length string))
                (values nil nil)
                (values v t))))
      (error () (values nil nil)))))

;;; accessors that never signal
(defun jget (object key &optional default)
  (if (hash-table-p object) (gethash key object default) default))

(defun jstring (object key)
  (let ((v (jget object key)))
    (and (stringp v) v)))

(defun jint (object key &optional (default 0))
  (let ((v (jget object key)))
    (if (integerp v) v default)))

(defun json-escape-string (string stream)
  (write-char #\" stream)
  (loop for ch across (or string "") do
    (case ch
      (#\" (write-string "\\\"" stream))
      (#\\ (write-string "\\\\" stream))
      (#\Newline (write-string "\\n" stream))
      (#\Return (write-string "\\r" stream))
      (#\Tab (write-string "\\t" stream))
      (t (if (< (char-code ch) #x20)
             (format stream "\\u~4,'0x" (char-code ch))
             (write-char ch stream)))))
  (write-char #\" stream))

(defun json-render (value stream)
  "Print a parsed JSON value back out, for logs."
  (typecase value
    (hash-table
     (write-char #\{ stream)
     (let ((first t))
       (maphash (lambda (k v)
                  (if first (setf first nil) (write-char #\, stream))
                  (json-escape-string k stream)
                  (write-char #\: stream)
                  (json-render v stream))
                value))
     (write-char #\} stream))
    (string (json-escape-string value stream))
    (vector
     (write-char #\[ stream)
     (loop for i below (length value)
           do (when (plusp i) (write-char #\, stream))
              (json-render (aref value i) stream))
     (write-char #\] stream))
    (t (format stream "~a" value))))

(defun json-brief (value &optional (limit 240))
  (let ((s (with-output-to-string (o) (json-render value o))))
    (subseq s 0 (min limit (length s)))))

(defun event-json (sig unit depth blocked)
  "The wire shape: {\"sig\":..,\"unit\":..,\"depth\":N,\"blocked\":bool}"
  (with-output-to-string (s)
    (write-string "{\"sig\":" s)
    (json-escape-string sig s)
    (format s ",\"unit\":\"~a\",\"depth\":~d,\"blocked\":~a}"
            unit depth (if blocked "true" "false"))))

;;; ===================================================================
;;; 3. transport: a byte pipe, either an openssl child (TLS) or a socket
;;; ===================================================================

;;; A transport is a byte pipe.  Its slots hold thunks, not streams, so that
;;; a character pipe (the openssl child) and a socket look alike from above:
;;; READER returns an octet or :EOF, WRITER takes an octet vector.
(defstruct (transport (:constructor make-transport
                                    (&key kind reader writer flusher
                                          input output process)))
  (kind :tls)
  reader
  writer
  flusher
  input
  output
  process
  (lock (make-mutex :name "chain-radar/transport"))
  (closed nil))

(defun transport-write (tr octets)
  (with-mutex ((transport-lock tr))
    (when (transport-closed tr) (error "transport closed"))
    (funcall (transport-writer tr) octets)
    (funcall (transport-flusher tr))))

(defun transport-read-byte (tr)
  (funcall (transport-reader tr)))

(defun transport-close (tr)
  (when tr
    (with-mutex ((transport-lock tr))
      (unless (transport-closed tr)
        (setf (transport-closed tr) t)
        (ignore-errors (funcall (transport-flusher tr)))
        (let ((proc (transport-process tr)))
          (ignore-errors (close (transport-output tr) :abort t))
          (when proc
            (ignore-errors (sb-ext:process-kill proc 15))
            (ignore-errors (sb-ext:process-close proc)))
          (ignore-errors (close (transport-input tr) :abort t))))))
  (values))

(defun parse-uri (uri)
  "wss://host:port/path -> (values scheme host port path)"
  (let ((mark (search "://" uri)))
    (unless mark (error "not a uri: ~s" uri))
    (let* ((scheme (string-downcase (subseq uri 0 mark)))
           (rest (subseq uri (+ mark 3)))
           (slash (position #\/ rest))
           (authority (if slash (subseq rest 0 slash) rest))
           (path (if slash (subseq rest slash) "/"))
           (colon (position #\: authority))
           (host (if colon (subseq authority 0 colon) authority))
           (port (if colon
                     (parse-integer authority :start (1+ colon) :junk-allowed t)
                     (if (string= scheme "wss") 443 80))))
      (values scheme host (or port 443) path))))

(defun resolve-host (host)
  (if (every (lambda (c) (or (digit-char-p c) (char= c #\.))) host)
      host
      (sb-bsd-sockets:host-ent-address (sb-bsd-sockets:get-host-by-name host))))

(defun plain-transport (host port)
  "ws:// -- a bare TCP socket, used for local endpoints and tests."
  (let* ((sock (make-instance 'sb-bsd-sockets:inet-socket :type :stream :protocol :tcp))
         (stream nil))
    (sb-bsd-sockets:socket-connect sock (resolve-host host) port)
    (setf stream (sb-bsd-sockets:socket-make-stream
                  sock :input t :output t :element-type '(unsigned-byte 8)
                       :buffering :none))
    (make-transport :kind :plain
                    :input stream :output stream
                    :reader (lambda () (read-byte stream nil :eof))
                    :writer (lambda (octets) (write-sequence octets stream))
                    :flusher (lambda () (finish-output stream)))))

(defun octets->latin1 (octets)
  "SBCL hands us a *character* pipe to the openssl child and offers no binary
one, so the pipe speaks latin-1: one character is exactly one octet."
  (let ((s (make-string (length octets))))
    (dotimes (i (length octets) s)
      (setf (char s i) (code-char (aref octets i))))))

(defun tls-transport (host port)
  "wss:// -- TLS is carried by an `openssl s_client' child whose stdin and
stdout are ours, so the module needs no Lisp TLS library at all."
  (let* ((proc (sb-ext:run-program
                 "openssl"
                 (list "s_client" "-quiet" "-verify_quiet"
                       "-connect" (format nil "~a:~d" host port)
                       "-servername" host)
                 :input :stream :output :stream
                 :search t
                 :error "/dev/null"
                 :if-error-exists :supersede
                 :external-format :latin-1
                 :wait nil))
         (in (sb-ext:process-output proc))
         (out (sb-ext:process-input proc)))
    (make-transport :kind :tls
                    :input in :output out :process proc
                    :reader (lambda ()
                              (let ((c (read-char in nil nil)))
                                (if c (char-code c) :eof)))
                    :writer (lambda (octets)
                              (write-string (octets->latin1 octets) out))
                    :flusher (lambda () (finish-output out)))))

(defun open-transport (uri)
  (multiple-value-bind (scheme host port) (parse-uri uri)
    (cond ((string= scheme "wss") (tls-transport host port))
          ((string= scheme "ws") (plain-transport host port))
          (t (error "unsupported scheme ~a" scheme)))))

;;; ===================================================================
;;; 4. WebSocket client (RFC 6455, client masking)
;;; ===================================================================

(defconstant +op-cont+ 0)
(defconstant +op-text+ 1)
(defconstant +op-binary+ 2)
(defconstant +op-close+ 8)
(defconstant +op-ping+ 9)
(defconstant +op-pong+ 10)

(defun crlf-lines (&rest lines)
  (with-output-to-string (s)
    (dolist (l lines) (write-string l s) (write-char #\Return s) (write-char #\Newline s))
    (write-char #\Return s) (write-char #\Newline s)))

(defun ws-encode-frame (payload &key (opcode +op-text+) (fin t))
  "Client -> server frame; always masked, as the RFC demands."
  (let* ((data (if (stringp payload) (utf8-encode payload) payload))
         (n (length data))
         (buf (make-array 64 :element-type '(unsigned-byte 8)
                             :adjustable t :fill-pointer 0)))
    (flet ((put (b) (vector-push-extend b buf)))
      (put (logior (if fin #x80 0) (logand opcode #x0f)))
      (cond ((< n 126) (put (logior #x80 n)))
            ((<= n 65535) (put (logior #x80 126)) (put (ldb (byte 8 8) n)) (put (ldb (byte 8 0) n)))
            (t (put (logior #x80 127)) (loop for i from 7 downto 0 do (put (ldb (byte 8 (* 8 i)) n)))))
      (let ((mask (random-octets 4)))
        (loop for b across mask do (put b))
        (loop for i below n do (put (logxor (aref data i) (aref mask (mod i 4)))))))
    (subseq buf 0 (fill-pointer buf))))

;;; Everything after the first header octet.  Returns a frame plist or :EOF.
(defun %ws-frame-body (tr b0)
  (catch 'ws-eof
    (flet ((rb ()
             (let ((b (transport-read-byte tr)))
               (if (eq b :eof) (throw 'ws-eof :eof) b))))
      (let* ((b1 (rb))
             (fin (logbitp 7 b0))
             (op (logand b0 #x0f))
             (masked (logbitp 7 b1))
             (len (logand b1 #x7f)))
        (when (= len 126) (setf len (logior (ash (rb) 8) (rb))))
        (when (= len 127)
          (setf len 0)
          (dotimes (i 8) (setf len (logior (ash len 8) (rb)))))
        (let ((mask (when masked (list (rb) (rb) (rb) (rb))))
              (payload (make-array len :element-type '(unsigned-byte 8))))
          (dotimes (i len) (setf (aref payload i) (rb)))
          (when mask
            (loop for i below len
                  do (setf (aref payload i)
                           (logxor (aref payload i) (nth (mod i 4) mask)))))
          (list :fin fin :op op :payload payload))))))

(defun ws-read-frame (tr &key (idle 1) (rest-timeout 45))
  "One frame, or :EOF, or :IDLE when nothing arrived inside IDLE seconds, or
:STALL mid-frame.  The first octet is waited for briefly on purpose: STOP-ALL
must be able to reach into a quiet connection without waiting out a minute."
  (let ((b0 (handler-case (sb-sys:with-deadline (:seconds idle) (transport-read-byte tr))
              (sb-sys:deadline-timeout () (return-from ws-read-frame :idle)))))
    (when (eq b0 :eof) (return-from ws-read-frame :eof))
    (handler-case
        (sb-sys:with-deadline (:seconds rest-timeout) (%ws-frame-body tr b0))
      (sb-sys:deadline-timeout () :stall))))

(defun read-http-head (source &key (limit 32768))
  "Read up to CRLFCRLF.  SOURCE is a transport or a byte stream."
  (let ((buf (make-array 256 :element-type '(unsigned-byte 8)
                              :adjustable t :fill-pointer 0)))
    (flet ((next ()
             (etypecase source
               (transport (transport-read-byte source))
               (stream (read-byte source nil :eof)))))
      (loop
        (let ((b (next)))
          (when (eq b :eof) (return (values (utf8-decode (subseq buf 0 (fill-pointer buf))) nil)))
          (vector-push-extend b buf)
          (when (> (fill-pointer buf) limit)
            (return (values (utf8-decode (subseq buf 0 (fill-pointer buf))) nil)))
          (let ((n (fill-pointer buf)))
            (when (and (>= n 4)
                       (= (aref buf (- n 1)) 10) (= (aref buf (- n 2)) 13)
                       (= (aref buf (- n 3)) 10) (= (aref buf (- n 4)) 13))
              (return (values (utf8-decode (subseq buf 0 n)) t)))))))))

(defun ws-open (uri &key (timeout 20))
  (multiple-value-bind (scheme host port path) (parse-uri uri)
    (let ((tr (if (string= scheme "wss") (tls-transport host port) (plain-transport host port))))
      (handler-case
          (let ((key (base64-encode (random-octets 16))))
            (transport-write
             tr (utf8-encode
                 (crlf-lines (format nil "GET ~a HTTP/1.1" path)
                             (format nil "Host: ~a:~d" host port)
                             "Upgrade: websocket"
                             "Connection: Upgrade"
                             (format nil "Sec-WebSocket-Key: ~a" key)
                             "Sec-WebSocket-Version: 13")))
            (multiple-value-bind (head complete)
                (sb-sys:with-deadline (:seconds timeout) (read-http-head tr))
              (unless (and complete (search "101" head))
                (error "handshake failed: ~a"
                       (if head (subseq head 0 (min 160 (length head))) "no response")))
              tr))
        (error (e) (transport-close tr) (error e))))))

(defun ws-close (tr &key (timeout 2))
  (ignore-errors
   (sb-sys:with-deadline (:seconds timeout)
     (transport-write tr (ws-encode-frame (make-array 0 :element-type '(unsigned-byte 8))
                                          :opcode +op-close+))))
  (values))

;;; ===================================================================
;;; 5. classification
;;; ===================================================================

(defun classify (errored-p depth)
  "ERORED-P: the notification carried a non-null `err'.
DEPTH: number of log lines for the transaction.
Returns (values unit blocked-p)."
  (cond (errored-p (values "air" t))
        ((> (or depth 0) *armor-depth*) (values "armor" nil))
        (t (values "infantry" nil))))

(defun notification->event (msg)
  "A decoded logsNotification -> event JSON string, or NIL if it is not one."
  (let* ((params (jget msg "params"))
         (result (jget params "result"))
         (value (jget result "value")))
    (when (hash-table-p value)
      (let* ((sig (or (jstring value "signature") (jstring result "signature") ""))
             (err (jget value "err" :null))
             (logs (jget value "logs"))
             (depth (if (vectorp logs) (length logs) 0)))
        (multiple-value-bind (unit blocked) (classify (not (eq err :null)) depth)
          (values (event-json sig unit depth blocked) unit depth blocked sig))))))

;;; ===================================================================
;;; 6. the subscription client
;;; ===================================================================

(defvar *running* nil)
(defvar *listener* nil)
(defvar *transport* nil)
(defvar *transport-lock* (make-mutex :name "chain-radar/current"))
(defvar *sub-id* nil)

;; Counters are FIXNUM globals: ATOMIC-INCF needs a proclaim'd type, and
;; every thread touches them.
(declaim (type fixnum *events* *reconnects* *bad-json* *notifications* *pongs*))
(sb-ext:defglobal *events* 0)
(sb-ext:defglobal *reconnects* 0)
(sb-ext:defglobal *bad-json* 0)
(sb-ext:defglobal *notifications* 0)
(sb-ext:defglobal *pongs* 0)

(defun current-transport ()
  (with-mutex (*transport-lock*) *transport*))

(defun set-current-transport (tr)
  (with-mutex (*transport-lock*) (setf *transport* tr)))

(defun subscribe-request (id)
  (with-output-to-string (s)
    (format s "{\"jsonrpc\":\"2.0\",\"id\":~d,\"method\":\"logsSubscribe\",\"params\":[{\"mentions\":[" id)
    (json-escape-string *mention* s)
    (format s "]},{\"commitment\":") 
    (json-escape-string *commitment* s)
    (write-string "}]}" s)))

(defun send-subscribe (tr &optional (id 1))
  (transport-write tr (ws-encode-frame (subscribe-request id))))

(defun dispatch-text (text)
  "One WebSocket text message in; classification out."
  (count* *notifications*)
  (multiple-value-bind (msg ok) (json-parse text)
    (cond
      ((not ok) (count* *bad-json*) (log* "malformed JSON (~d bytes) ignored" (length text)))
      ((stringp (jget msg "method"))
       (when (string= (jget msg "method") "logsNotification")
         (handler-case
             (multiple-value-bind (json unit depth blocked sig) (notification->event msg)
               (when json
                 (publish json)
                 (count* *events*)
                 (when *verbose*
                   (log* "~a depth=~d ~a ~a" unit depth
                         (if blocked "blocked" "ok     ")
                         (subseq sig 0 (min 16 (length sig)))))))
           (error (e) (count* *bad-json*) (log* "notification error: ~a" e)))))
      ((jget msg "result") (setf *sub-id* (jget msg "result")) (log* "subscribed, id=~a" *sub-id*))
      ((jget msg "error") (log* "rpc error: ~a" (json-brief (jget msg "error"))))
      (t nil))))

(defun concat-octets (chunks)
  (let* ((n (reduce #'+ chunks :key #'length :initial-value 0))
         (out (make-array n :element-type '(unsigned-byte 8)))
         (o 0))
    (dolist (c chunks out)
      (replace out c :start1 o)
      (incf o (length c)))))

(defun receive-loop (tr)
  "Read frames until the peer closes, the socket misbehaves, or we are told
to stop.  Returns the keyword saying which."
  (let ((frag nil) (idle 0))
    (loop
      (let ((frame (handler-case (ws-read-frame tr)
                     (error (e) (list :error e)))))
        (cond
          ((eq frame :idle)
           (incf idle)
           ;; A quiet second is also how STOP-ALL reaches in here.
           (cond ((not (and *running* (eq (current-transport) tr))) (return :stopped))
                 ((>= idle *read-timeout*)
                  (log* "~ds of silence, reconnecting" *read-timeout*)
                  (return :timeout))))
          ((eq frame :eof) (return :eof))
          ((eq frame :stall) (log* "stalled mid-frame, reconnecting") (return :stall))
          ((and (consp frame) (eq (first frame) :error))
           (log* "socket error: ~a" (second frame))
           (return :error))
          (t
           (setf idle 0)
           (let ((op (getf frame :op)) (fin (getf frame :fin)) (payload (getf frame :payload)))
             (cond
               ((= op +op-text+)
                (if fin (dispatch-text (utf8-decode payload))
                    (setf frag (list payload))))
               ((= op +op-cont+)
                (when frag
                  (push payload frag)
                  (when fin
                    (dispatch-text (utf8-decode (concat-octets (nreverse frag))))
                    (setf frag nil))))
               ((= op +op-ping+)
                (ignore-errors (transport-write tr (ws-encode-frame payload :opcode +op-pong+))))
               ((= op +op-pong+) (count* *pongs*))
               ((= op +op-close+)
                (ignore-errors (transport-write
                                tr (ws-encode-frame (make-array 0 :element-type '(unsigned-byte 8))
                                                    :opcode +op-close+)))
                (return :closed))
               ((= op +op-binary+)
                (when fin (dispatch-text (utf8-decode payload))))
               (t nil)))))))))

(defun ping-loop (tr)
  "Periodic keepalive. Dies as soon as TR is no longer the live transport."
  (loop while (and *running* (eq (current-transport) tr))
        do (loop repeat *ping-interval*
                 while (and *running* (eq (current-transport) tr))
                 do (sleep 1))
           (when (and *running* (eq (current-transport) tr))
             (handler-case
                 (transport-write tr (ws-encode-frame "" :opcode +op-ping+))
               (error (e)
                 (log* "ping failed: ~a" e)
                 (transport-close tr))))))

(defun client-loop ()
  "Connect, subscribe, read; on any failure back off and try again."
  (let ((backoff 1))
    (loop while *running*
          do (let ((tr nil))
               (handler-case
                   (progn
                     (setf tr (ws-open *endpoint*))
                     (set-current-transport tr)
                     (send-subscribe tr)
                     (log* "connected to ~a" *endpoint*)
                     (setf backoff 1)
                     (let ((pinger (spawn "chain-radar-ping" (lambda () (ping-loop tr)))))
                       (unwind-protect
                            (receive-loop tr)
                         (set-current-transport nil)
                         (setf *sub-id* nil)
                         (ignore-errors (ws-close tr))
                         (ignore-errors (sb-thread:join-thread pinger :timeout 5 :default nil))
                         (transport-close tr))))
                 (error (e)
                   (when *running* (log* "connection lost: ~a" e))
                   (ignore-errors (transport-close tr))))
               (when *running*
                 (count* *reconnects*)
                 (log* "reconnecting in ~ds" backoff)
                 (loop repeat backoff while *running* do (sleep 1))
                 (setf backoff (min *max-backoff* (* 2 backoff))))))))

;;; ===================================================================
;;; 7. SSE fan-out
;;; ===================================================================

(defstruct (subscriber (:constructor make-subscriber (stream)))
  stream
  (alive t)
  (since (get-universal-time))
  (sent 0))

(defvar *subscribers* '())
(defvar *subscribers-lock* (make-mutex :name "chain-radar/subscribers"))

(defun subscriber-count ()
  (with-mutex (*subscribers-lock*) (length *subscribers*)))

(defun subscriber-add (stream)
  (let ((s (make-subscriber stream)))
    (with-mutex (*subscribers-lock*) (push s *subscribers*))
    (log* "sse client attached (~d live)" (subscriber-count))
    s))

(defun subscriber-drop (s)
  (with-mutex (*subscribers-lock*) (setf *subscribers* (delete s *subscribers*)))
  (setf (subscriber-alive s) nil))

(defun send-chunk (s bytes)
  (handler-case
      (progn
        (sb-sys:with-deadline (:seconds 5)
          (write-sequence bytes (subscriber-stream s))
          (finish-output (subscriber-stream s)))
        (incf (subscriber-sent s))
        t)
    (sb-sys:deadline-timeout () nil)
    (error () nil)))

(defun broadcast (chunk)
  "CHUNK is a complete SSE frame, e.g. \"data: {...}\\n\\n\"."
  (when (plusp (length chunk))
    (let ((bytes (utf8-encode chunk)))
      (dolist (s (with-mutex (*subscribers-lock*) (copy-list *subscribers*)))
        (unless (and (subscriber-alive s) (send-chunk s bytes))
          (subscriber-drop s))))))

(defun publish (json)
  (broadcast (format nil "data: ~a~2%" json)))

;;; ---- HTTP side ----------------------------------------------------

(defun split-words (string)
  (loop for start = 0 then (1+ end)
        for end = (position #\Space string :start start)
        collect (subseq string start (or end (length string)))
        while end))

(defun write-crlf (stream string)
  (write-string string stream)
  (write-char #\Return stream)
  (write-char #\Newline stream))

(defun http-head (status &rest headers)
  (with-output-to-string (s)
    (write-crlf s (format nil "HTTP/1.1 ~a" status))
    (dolist (h headers) (write-crlf s h))
    (write-crlf s "")))

(defparameter +index-html+
  "<!doctype html><meta charset=utf-8><title>chain-radar</title>
<style>
 body{font:13px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace;background:#0b0e13;color:#c7d0dd;margin:0;padding:18px}
 h1{font-size:14px;font-weight:600;color:#8fa3bf;margin:0 0 10px}
 li{list-style:none;padding:2px 0;border-bottom:1px solid #161c25;display:flex;gap:12px}
 .unit{width:9ch;font-weight:600}
 .air .unit{color:#7ec8ff}.armor .unit{color:#ffc86b}.infantry .unit{color:#8ee98a}
 .meta{color:#5c6b80}.sig{color:#8fa3bf;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
 #hdr{color:#5c6b80;margin-bottom:10px}
</style>
<h1>chain-radar</h1><div id=hdr>connecting...</div><ul id=log></ul>
<script>
const log = document.getElementById('log'), hdr = document.getElementById('hdr'), es = new EventSource('/events');
let n = 0;
es.onmessage = e => {
  let d; try { d = JSON.parse(e.data) } catch (_) { return }
  n++;
  hdr.textContent = n + ' events @ ' + new Date().toLocaleTimeString() + ' - ' + d.unit + (d.blocked ? ' BLOCKED' : '');
  const li = document.createElement('li');
  li.className = d.unit;
  li.innerHTML = '<span class=unit>' + d.unit + '</span><span class=meta>depth ' + d.depth +
                 '</span><span class=meta>' + (d.blocked ? 'blocked' : 'ok') +
                 '</span><span class=sig>' + d.sig + '</span>';
  log.prepend(li);
  while (log.childNodes.length > 250) log.lastChild.remove();
};
es.onerror = () => { hdr.textContent = 'reconnecting...' };
</script>")

(defun status-json ()
  (format nil "{\"running\":~a,\"endpoint\":~a,\"mention\":~a,\"subscribed\":~a,\"events\":~d,\"notifications\":~d,\"reconnects\":~d,\"bad_json\":~d,\"sse_clients\":~d}"
          (if *running* "true" "false")
          (with-output-to-string (s) (json-escape-string *endpoint* s))
          (with-output-to-string (s) (json-escape-string *mention* s))
          (if *sub-id* "true" "false")
          *events* *notifications* *reconnects* *bad-json* (subscriber-count)))

(defun send-response (stream status content-type body)
  (let ((bytes (utf8-encode body)))
    (write-sequence
     (utf8-encode (apply #'http-head status
                         (list (format nil "Content-Type: ~a" content-type)
                               (format nil "Content-Length: ~d" (length bytes))
                               "Access-Control-Allow-Origin: *"
                               "Connection: close")))
     stream)
    (write-sequence bytes stream)
    (finish-output stream)))

(defun handle-sse (stream)
  (write-sequence
   (utf8-encode (http-head "200 OK"
                           "Content-Type: text/event-stream; charset=utf-8"
                           "Cache-Control: no-cache, no-transform"
                           "Connection: keep-alive"
                           "Access-Control-Allow-Origin: *"
                           "X-Accel-Buffering: no"))
   stream)
  (write-sequence (utf8-encode (format nil "retry: 1500~2%" ))
                  stream)
  (finish-output stream)
  (let ((me (subscriber-add stream)))
    (unwind-protect
         ;; Idle loop: the client never speaks, so a read that answers :eof
         ;; is exactly a disconnect.  Broadcasts happen from other threads.
         (loop while (and *running* (subscriber-alive me))
               do (handler-case
                      (sb-sys:with-deadline (:seconds 30)
                        (when (eq (read-byte stream nil :eof) :eof)
                          (return)))
                    (sb-sys:deadline-timeout () nil)
                    (error () (return))))
      (subscriber-drop me))))

(defun handle-request (client)
  (let ((stream (sb-bsd-sockets:socket-make-stream
                 client :input t :output t :element-type '(unsigned-byte 8)
                        :buffering :none)))
    (unwind-protect
         (handler-case
             (multiple-value-bind (head complete)
                 (sb-sys:with-deadline (:seconds 10) (read-http-head stream))
               (when complete
                 (let* ((words (split-words (or (first (split-lines head)) "")))
                        (method (first words))
                        (target (second words))
                        (q (and target (position #\? target)))
                        (path (if q (subseq target 0 q) target)))
                   (cond
                     ((null target) nil)
                     ((and (string= method "GET") (string= path "/events"))
                      (handle-sse stream))
                     ((and (string= method "GET") (string= path "/status"))
                      (send-response stream "200 OK" "application/json" (status-json)))
                     ((and (string= method "GET") (member path '("/" "/index.html") :test #'string=))
                      (send-response stream "200 OK" "text/html; charset=utf-8" +index-html+))
                     (t (send-response stream "404 Not Found" "text/plain" "not found")))))
               (unless complete (log* "incomplete request head")))
           (error (e) (log* "request error: ~a" e)))
      (ignore-errors (close stream :abort t)))))

(defun split-lines (string)
  "Split on newlines; a CR before a newline is dropped.  The tail after the
last newline counts as a line too (that was a bug once)."
  (let ((out '()) (start 0) (n (length string)))
    (loop for i from 0 to n
          when (or (= i n) (eql (char string i) #\Newline))
            do (push (string-right-trim '(#\Return) (subseq string start i)) out)
               (setf start (1+ i)))
    (nreverse out)))

(defun accept-loop (sock)
  (loop while *running*
        do (handler-case
               (let ((client (sb-bsd-sockets:socket-accept sock)))
                 (ignore-errors (setf (sb-bsd-sockets:sockopt-tcp-nodelay client) t))
                 (spawn "chain-radar-sse-client" (lambda () (handle-request client))))
             (error (e)
               (unless *running* (return))
               (log* "accept error: ~a" e)
               (sleep 0.5)))))

(defun heartbeat-loop ()
  (loop while *running*
        do (loop repeat 15 while *running* do (sleep 1))
           (when *running*
             (ignore-errors (broadcast (format nil ": hb ~d~2%" (get-universal-time)))))))

;;; ===================================================================
;;; 8. lifecycle
;;; ===================================================================

(defun open-listener (port)
  (let ((sock (make-instance 'sb-bsd-sockets:inet-socket :type :stream :protocol :tcp)))
    (setf (sb-bsd-sockets:sockopt-reuse-address sock) t)
    (sb-bsd-sockets:socket-bind sock (sb-bsd-sockets:make-inet-address "0.0.0.0") port)
    (sb-bsd-sockets:socket-listen sock 128)
    sock))

(defun running-p () (and *running* t))

(defun start-all (&optional (port 8080))
  "Start the radar: subscribe to Solana logs and fan them out as SSE on PORT.
Idempotent -- an already running radar is stopped first. Returns PORT."
  (stop-all)
  (setf *random-state* (sb-ext:seed-random-state t))
  (setf *port* port *sub-id* nil *events* 0 *notifications* 0
        *reconnects* 0 *bad-json* 0 *pongs* 0)
  (let ((sock (open-listener port)))
    (setf *listener* sock *running* t)
    (spawn "chain-radar-accept" (lambda () (accept-loop sock)))
    (spawn "chain-radar-heartbeat" #'heartbeat-loop)
    (spawn "chain-radar-client" #'client-loop)
    (log* "radar up: http://127.0.0.1:~d/events  ->  ~a" port *endpoint*)
    port))

(defun stop-all ()
  "Stop every thread and close every socket.  Safe to call when idle, and
safe to call twice: teardown happens even if RUNNING is already NIL."
  (setf *running* nil)
  (let ((tr (current-transport)))
    (when tr
      (set-current-transport nil)
      (ignore-errors (ws-close tr))
      (ignore-errors (transport-close tr))))
  (when *listener*
    (ignore-errors (sb-bsd-sockets:socket-close *listener*))
    (setf *listener* nil))
  (dolist (s (with-mutex (*subscribers-lock*) (copy-list *subscribers*)))
    (ignore-errors (close (subscriber-stream s) :abort t)))
  (with-mutex (*subscribers-lock*) (setf *subscribers* '()))
  (let ((me sb-thread:*current-thread*))
    (dolist (th (sb-thread:list-all-threads))
      (when (and (typep th 'sb-thread:thread)
                 (not (eq th me))
                 (let ((name (sb-thread:thread-name th)))
                   (and name (search "chain-radar" name))))
        (ignore-errors (sb-thread:join-thread th :timeout 5 :default nil)))))
  (setf *sub-id* nil)
  (log* "radar down")
  (values))

(defun status ()
  "A plist snapshot, for humans and for tests."
  (list :running *running*
        :port *port*
        :endpoint *endpoint*
        :mention *mention*
        :subscribed (and *sub-id* t)
        :connected (and (current-transport) t)
        :events *events*
        :notifications *notifications*
        :reconnects *reconnects*
        :pongs *pongs*
        :bad-json *bad-json*
        :sse-clients (subscriber-count)))
