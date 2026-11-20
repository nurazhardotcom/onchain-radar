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
;;;;   curl -s   localhost:8080/status    ; counters, as JSON
;;;;   curl -N   localhost:8080/events    ; the stream: data: {...} per event
;;;;   curl -s   localhost:8080/metrics   ; the same numbers for Prometheus
;;;;   curl -s  'localhost:8080/recent?n=50&unit=armor'
;;;;   curl -si  localhost:8080/healthz   ; 200 healthy, 503 silent
;;;;   open      http://127.0.0.1:8080/   ; the street (hud.html): every
;;;;                                        event is a person boarding a bus
;;;;
;;;;   Wire format, one event per line (the id is the SSE Last-Event-ID):
;;;;     id: 8123
;;;;     data: {"sig":"4fT...","unit":"armor","depth":117,"blocked":false}
;;;;
;;;;   A client that drops reconnects with the browser's Last-Event-ID and
;;;;   the radar replays what its ring still holds (section 9), so a refresh
;;;;   or a flaky link loses nothing; GET /recent?n=50 reads the ring whole.
;;;;
;;;; Knobs: *endpoint* *mentions* (a list of mints) *commitment* *armor-cu*
;;;; (compute units above which a transaction is armour, 200000) *armor-depth*
;;;; (log lines, used only when the logs carry no compute-unit line, 25)
;;;; *ping-interval* *read-timeout* *max-backoff* *ring-size* *queue-limit*
;;;; *verbose*.  Each also reads RADAR_* from the environment: ENV-CONFIG,
;;;; called by START-ALL.
;;;;
;;;; Classification (see CLASSIFY):
;;;;   program error in the notification    -> "air"      blocked = T
;;;;   compute units consumed > 200000      -> "armor"    blocked = NIL
;;;;   no CU line and log lines > 25        -> "armor"    blocked = NIL
;;;;   everything else                      -> "infantry" blocked = NIL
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
           #:classify #:event-json #:env-config #:mentions-list
           #:*endpoint* #:*mention* #:*mentions* #:*commitment*
           #:*armor-depth* #:*armor-cu* #:*port* #:*ring-size* #:*queue-limit*
           #:*read-timeout* #:*ping-interval* #:*max-backoff* #:*verbose*
           #:*hud-path* #:*ring-size* #:*queue-limit*))

(in-package #:chain-radar)

;;; Defined further down (the file reads top-down); declared here so the
;;; compiler stays quiet about the forward references.
(declaim (ftype function jp-value jp-array jp-object jp-string
                    jp-literal jp-number jp-hex4 jp-hex4-at
                    publish split-lines stop-all silent-for healthy-p
                    health-json ring-since ring-recent ring-frame recent-json
                    http-headers header query-int json-string-of
                    subscriber-writer subq-push subq-pop
                    metrics-text ring-used query-param healthy-p subscriber-count
                    send-response serve-hud hud-file hud-html slurp-text))

;;; ===================================================================
;;; 0. knobs
;;; ===================================================================

(defvar *endpoint* "wss://api.mainnet-beta.solana.com"
  "WebSocket RPC endpoint of the cluster.")

(defvar *mention* "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
  "Account whose log mentions we subscribe to (USDC mint).  Kept for the
single-mint case; MENTIONS-LIST is what the subscription uses.")

(defvar *mentions* nil
  "List of mints to subscribe to.  NIL means (LIST *MENTION*).")

(defun mentions-list ()
  "The mints the radar watches."
  (if *mentions* (copy-list *mentions*) (list *mention*)))

(defvar *commitment* "confirmed")

(defvar *armor-cu* 200000
  "Compute units consumed above this are armour: a heavy transaction.  A plain
token transfer spends a few thousand; a routed swap, tens of thousands.  On the
live USDC stream 200k is about the ninetieth percentile -- roughly one event in
ten is armour.")

(defvar *armor-depth* 25
  "Log lines above this are armour, used only when the runtime logged no
compute-unit line (see CLASSIFY).")

(defvar *ring-size* 2048
  "Events kept for Last-Event-ID replay and GET /recent.")

(defvar *source-dir*
  (let ((here (or *compile-file-truename* *load-truename*)))
    (and here (make-pathname :name nil :type nil :defaults here)))
  "Where this file was loaded from, so HUD-FILE can find hud.html beside it.")

(defvar *hud-path* nil
  "hud.html by absolute path; otherwise $RADAR_HUD, then *SOURCE-DIR*, then
$PWD.  Set it before START-ALL if the page lives elsewhere.")

(defvar *hud-cache* nil
  "(mtime . text) of the HUD page, so a burst of GET / does not re-read the
disk and an edit is still picked up on the next request.")

(defvar *replay-initial* 200
  "Events replayed to a client that sends no Last-Event-ID: a fresh browser
gets the recent past, not the whole ring.")

(defvar *queue-limit* 256
  "Frames buffered per subscriber.  Beyond this the oldest is dropped, so a
slow browser lags behind but never blocks the publisher.")

(defvar *ping-interval* 20
  "Seconds between WebSocket pings when the stream is idle.")

(defvar *read-timeout* 60
  "Seconds with no frame before we declare the socket dead and reconnect.")

(defvar *max-backoff* 30)
(defvar *verbose* t)
(defvar *port* 8080)

;;; ---- the environment: RADAR_* overrides the defaults ---------------
;;; A container or a systemd unit should not have to rewrite Lisp to move a
;;; port or watch a different mint.

(defvar *env-overrides* nil
  "Alist of NAME -> value read before the real environment.  For tests, and
for an embedding image that would rather not use setenv.")

(defun getenv-str (name)
  "Non-empty, trimmed value of the environment variable NAME, else NIL."
  (let ((v (or (cdr (assoc name *env-overrides* :test #'string-equal))
                (sb-ext:posix-getenv name))))
    (when v
      (let ((v (string-trim '(#\Space #\Tab #\Return) v)))
        (and (plusp (length v)) v)))))

(defun split-on (char string)
  "Split STRING at every CHAR; trims, keeps empty pieces out."
  (remove-if #'zerop
             (loop for start = 0 then (1+ end)
                   for end = (position char string :start start)
                   collect (string-trim '(#\Space #\Tab) (subseq string start (or end (length string))))
                   while end)
             :key #'length))

(defun env-config ()
  "Apply RADAR_* over the defaults, so deployment needs no Lisp edit.
Returns the effective port.  Variables: RADAR_PORT RADAR_ENDPOINT
RADAR_MENTIONS (comma separated) RADAR_MENTION RADAR_COMMITMENT
RADAR_ARMOR_CU RADAR_ARMOR_DEPTH RADAR_RING_SIZE RADAR_QUEUE_LIMIT
RADAR_PING_INTERVAL RADAR_READ_TIMEOUT RADAR_MAX_BACKOFF RADAR_VERBOSE."
  (flet ((num (name place)
           (let ((v (getenv-str name)))
             (when v
               (let ((n (parse-integer v :junk-allowed t)))
                 (when n (setf (symbol-value place) n)))))))
    (let ((v (getenv-str "RADAR_ENDPOINT"))) (when v (setf *endpoint* v)))
    (let ((v (getenv-str "RADAR_MENTIONS")))
      (when v
        (let ((mints (split-on #\, v)))
          (when mints (setf *mentions* mints *mention* (first mints))))))
    (let ((v (getenv-str "RADAR_MENTION")))
      (when v (setf *mention* v *mentions* (list v))))
    (let ((v (getenv-str "RADAR_COMMITMENT"))) (when v (setf *commitment* v)))
    (let ((v (getenv-str "RADAR_PORT")))
      (when v (let ((n (parse-integer v :junk-allowed t))) (when n (setf *port* n)))))
    (let ((v (getenv-str "RADAR_VERBOSE")))
      (when v
        (setf *verbose* (not (member v '("0" "false" "no" "off") :test #'string-equal)))))
    (num "RADAR_ARMOR_CU" '*armor-cu*)
    (num "RADAR_ARMOR_DEPTH" '*armor-depth*)
    (num "RADAR_RING_SIZE" '*ring-size*)
    (num "RADAR_QUEUE_LIMIT" '*queue-limit*)
    (num "RADAR_PING_INTERVAL" '*ping-interval*)
    (num "RADAR_READ_TIMEOUT" '*read-timeout*)
    (num "RADAR_MAX_BACKOFF" '*max-backoff*)
    *port*))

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
    ((eql t) (write-string "true" stream))
    (null (write-string "false" stream))
    (t (format stream "~a" value))))

(defun json-brief (value &optional (limit 240))
  (let ((s (with-output-to-string (o) (json-render value o))))
    (subseq s 0 (min limit (length s)))))

(defun event-json (sig unit depth blocked &optional mint)
  "The wire shape:
{\"sig\":..,\"unit\":..,\"depth\":N,\"blocked\":bool[,\"mint\":..]}"
  (with-output-to-string (s)
    (write-string "{\"sig\":" s)
    (json-escape-string sig s)
    (format s ",\"unit\":\"~a\",\"depth\":~d,\"blocked\":~a"
            unit depth (if blocked "true" "false"))
    (when mint
      (write-string ",\"mint\":" s)
      (json-escape-string mint s))
    (write-char #\} s)))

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
                       ;; verify the chain; a bad certificate kills the
                       ;; child, the read sees EOF, the loop reconnects
                       "-verify_return_error" "-verify" "5"
                       "-servername" host
                       "-connect" (format nil "~a:~d" host port))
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

(defun compute-units-in (line)
  "N from \"<prog> consumed N of M compute units\", or NIL."
  (when (and (stringp line)
             (search " consumed " line)
             (search " compute units" line))
    (let* ((p (search " consumed " line))
                   (start (+ p 10))
                   (end (position #\Space line :start start)))
      (when end
        (let ((n (parse-integer line :start start :end end :junk-allowed t)))
          (and n (plusp n) n))))))

(defun compute-units (logs)
  "The largest compute-unit count the runtime logged, or NIL when the logs
carry none.  Each program invocation logs its consumption; the largest is the
closest thing the logs give to the transaction's total, and it is what
separates a transfer (a few thousand) from a routed swap (tens of thousands)."
  (when (vectorp logs)
    (let ((best nil))
      (loop for line across logs
            for n = (compute-units-in line)
            when n do (setf best (if best (max best n) n)))
      best)))

(defun classify (errored-p depth &optional (limit *armor-depth*))
  "ERORED-P: the notification carried a non-null `err'.
DEPTH: compute units consumed, or the log-line count when no CU was logged.
LIMIT: the armour threshold for that measure (*armor-cu* or *armor-depth*).
Returns (values unit blocked-p)."
  (cond (errored-p (values "air" t))
        ((> (or depth 0) (or limit 0)) (values "armor" nil))
        (t (values "infantry" nil))))

(defun detect-mint (logs)
  "Best effort: the watched mint whose address appears in the logs, else the
first watched mint.  The notification carries no account keys, so with a
single mint this is exact and with several it is a hint."
  (or (and (vectorp logs)
           (block found
             (loop for line across logs
                   when (stringp line)
                   do (dolist (m (mentions-list))
                        (when (search m line) (return-from found m))))
             nil))
      (first (mentions-list))))

(defun notification->event (msg &optional mint-hint)
  "A decoded logsNotification -> event JSON string, or NIL if it is not one.
Returns (values json unit depth blocked sig mint)."
  (let* ((params (jget msg "params"))
         (result (jget params "result"))
         (value (jget result "value")))
    (when (hash-table-p value)
      (let* ((sig (or (jstring value "signature") (jstring result "signature") ""))
             (err (jget value "err" :null))
             (logs (jget value "logs"))
             (cu (compute-units logs))
             (lines (if (vectorp logs) (length logs) 0))
             (depth (or cu lines))
             (limit (if cu *armor-cu* *armor-depth*))
             (mint (or mint-hint (detect-mint logs))))
        (multiple-value-bind (unit blocked) (classify (not (eq err :null)) depth limit)
          (values (event-json sig unit depth blocked mint)
                  unit depth blocked sig mint))))))

;;; ===================================================================
;;; 6. the subscription client
;;; ===================================================================

(defvar *running* nil)
(defvar *listener* nil)
(defvar *transport* nil)
(defvar *transport-lock* (make-mutex :name "chain-radar/current"))
(defvar *subs* (make-hash-table) "subscription id -> mint")
(defvar *subs-pending* (make-hash-table) "request id -> mint, until the ack")

(defun subscription-count () (hash-table-count *subs*))

(defun subscribed-p ()
  "Every watched mint has been acknowledged by the RPC."
  (and (plusp (subscription-count))
       (>= (subscription-count) (length (mentions-list)))))

(defun reset-subscriptions () (clrhash *subs*) (clrhash *subs-pending*))

;; Counters are FIXNUM globals: ATOMIC-INCF needs a proclaim'd type, and
;; every thread touches them.
(declaim (type fixnum *events* *reconnects* *bad-json* *notifications* *pongs*
                     *last-event-id* *last-event-time* *sse-dropped*
                     *unit-infantry* *unit-armor* *unit-air* *started-at*))
(sb-ext:defglobal *events* 0)
(sb-ext:defglobal *reconnects* 0)
(sb-ext:defglobal *bad-json* 0)
(sb-ext:defglobal *notifications* 0)
(sb-ext:defglobal *pongs* 0)
(sb-ext:defglobal *last-event-id* 0)
(sb-ext:defglobal *last-event-time* 0)
(sb-ext:defglobal *sse-dropped* 0)
;; Per-unit tallies and the start instant: what /metrics publishes.
(sb-ext:defglobal *unit-infantry* 0)
(sb-ext:defglobal *unit-armor* 0)
(sb-ext:defglobal *unit-air* 0)
(sb-ext:defglobal *started-at* 0)

(defun current-transport ()
  (with-mutex (*transport-lock*) *transport*))

(defun set-current-transport (tr)
  (with-mutex (*transport-lock*) (setf *transport* tr)))

(defun subscribe-request (id mint)
  "One logsSubscribe for one mint: Solana's mentions filter takes a single
address, so watching several mints means several subscriptions."
  (with-output-to-string (s)
    (format s "{\"jsonrpc\":\"2.0\",\"id\":~d,\"method\":\"logsSubscribe\",\"params\":[{\"mentions\":[" id)
    (json-escape-string mint s)
    (format s "]},{\"commitment\":")
    (json-escape-string *commitment* s)
    (write-string "}]}" s)))

(defun send-subscribe (tr)
  "Subscribe once per watched mint; remember which request asked for what."
  (loop for mint in (mentions-list)
        for id from 1
        do (setf (gethash id *subs-pending*) mint)
           (transport-write tr (ws-encode-frame (subscribe-request id mint)))
           (log* "asking for logs mentioning ~a (request ~d)" mint id)))

(defun note-subscription (msg)
  "{\"id\": request, \"result\": subscription} -- bind the two to the mint."
  (let ((req (jget msg "id"))
        (sid (jget msg "result")))
    (when (and (integerp req) (integerp sid))
      (let ((mint (gethash req *subs-pending*)))
        (when mint
          (setf (gethash sid *subs*) mint))
        (log* "subscribed to ~a as id ~d" (or mint "?") sid))))
  ;; HEALTHY-P judges silence; a fresh subscription is not silence, so the
  ;; moment every mint is acked counts as a heartbeat.
  (when (and (plusp (subscription-count))
             (>= (subscription-count) (length (mentions-list))))
    (setf *last-event-time* (get-universal-time))))

(defun count-unit (unit)
  "Tally one forwarded event.  Only the reader thread calls this."
  (cond ((string= unit "armor") (incf *unit-armor*))
        ((string= unit "air") (incf *unit-air*))
        (t (incf *unit-infantry*))))

(defun dispatch-text (text)
  "One WebSocket text message in; classification out."
  (count* *notifications*)
  (multiple-value-bind (msg ok) (json-parse text)
    (cond
      ((not ok) (count* *bad-json*) (log* "malformed JSON (~d bytes) ignored" (length text)))
      ((stringp (jget msg "method"))
       (when (string= (jget msg "method") "logsNotification")
         (handler-case
             (multiple-value-bind (json unit depth blocked sig mint)
                 (notification->event msg (gethash (jget (jget msg "params") "subscription")
                                                   *subs*))
               (when json
                 (publish json unit)
                 (count* *events*)
                 (count-unit unit)
                 (when *verbose*
                   (log* "~a depth=~d ~a ~a ~a" unit depth
                         (if blocked "blocked" "ok     ")
                         (subseq sig 0 (min 16 (length sig)))
                         (subseq (or mint "?") 0 (min 6 (length (or mint "?"))))))))
           (error (e) (count* *bad-json*) (log* "notification error: ~a" e)))))
      ((jget msg "result") (note-subscription msg))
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
                         (reset-subscriptions)
                         (ignore-errors (ws-close tr))
                         (ignore-errors (sb-thread:join-thread pinger :timeout 5 :default nil))
                         (transport-close tr))))
                 (error (e)
                   (when *running* (log* "connection lost: ~a" e))
                   (ignore-errors (transport-close tr))))
               (when *running*
                 (count* *reconnects*)
                 (log* "reconnecting in ~ds" backoff)
                 ;; in quarter seconds, so STOP-ALL is felt promptly
                 (loop repeat (* 4 backoff) while *running* do (sleep 0.25))
                 (setf backoff (min *max-backoff* (* 2 backoff))))))))

;;; ===================================================================
;;; 7. SSE fan-out
;;; ===================================================================

;;; ---- the replay ring (Last-Event-ID and /recent) -------------------
;;; Every published event gets an id and a slot; a reconnecting SSE client
;;; names the last id it saw and gets the rest, as long as the ring holds it.

(defstruct (ring-entry (:constructor make-ring-entry (id json &optional unit)))
  id json
  (unit nil))                      ; "infantry" | "armor" | "air", for /recent?unit=

(defvar *ring* #())
(defvar *ring-head* 0)
(defvar *ring-lock* (make-mutex :name "chain-radar/ring"))
(defun ring-init ()
  (with-mutex (*ring-lock*)
    (setf *ring* (make-array (max 1 *ring-size*) :initial-element nil)
          *ring-head* 0
          *last-event-id* 0
          *last-event-time* 0)))

(defun ring-push (json &optional unit)
  "File JSON under the next id; return the id."
  (with-mutex (*ring-lock*)
    (let ((id (incf *last-event-id*))
          (n (length *ring*)))
      (setf (aref *ring* *ring-head*) (make-ring-entry id json unit)
            *ring-head* (mod (1+ *ring-head*) n)
            *last-event-time* (get-universal-time))
      id)))

(defun ring-entries ()
  "Live entries, oldest first."
  (with-mutex (*ring-lock*)
    (sort (remove nil (coerce *ring* 'list)) #'< :key #'ring-entry-id)))

(defun ring-since (id)
  "Entries newer than ID (NIL means all of them)."
  (let ((id (or id 0)))
    (remove-if (lambda (e) (<= (ring-entry-id e) id)) (ring-entries))))

(defun ring-recent (n)
  (let* ((all (ring-entries))
         (k (min (max n 0) (length all))))
    (subseq all (- (length all) k))))

(defun ring-frame (e)
  "One SSE frame: id, then data."
  (format nil "id: ~d~%data: ~a~2%" (ring-entry-id e) (ring-entry-json e)))

(defun recent-json (n &optional unit)
  "The ring's last N events, each with its id, optionally just one unit.
\"unit\" is the classifier's word: infantry, armor or air."
  (let* ((want (and unit (string-downcase unit)))
         (all (remove-if-not (lambda (e) (or (null want) (equal want (ring-entry-unit e))))
                              (ring-entries)))
         (k (min (max n 0) (length all)))
         (picked (subseq all (- (length all) k))))
    (with-output-to-string (o)
      (write-string "{\"events\":[" o)
      (let ((sep ""))
        (loop for e in picked
              when (or (null want) (equal want (ring-entry-unit e)))
                do (write-string sep o)
                   (setf sep ",")
               (let ((m (nth-value 0 (json-parse (ring-entry-json e)))))
                 (if (hash-table-p m)
                     (progn (setf (gethash "id" m) (ring-entry-id e))
                            (json-render m o))
                     (progn (format o "{\"id\":~d,\"event\":" (ring-entry-id e))
                            (write-string (ring-entry-json e) o)
                            (write-char #\} o))))))
        (write-string "]}" o))))

;;; ---- subscribers: a queue and a writer thread each -------------------
;;; Publishing never writes; it enqueues.  A browser that stops reading fills
;;; its own queue and loses the oldest frames, and nobody else notices.

(defstruct (subscriber (:constructor make-subscriber (stream)))
  stream
  (alive t)
  (since (get-universal-time))
  (sent 0)
  (dropped 0)
  (in '())                         ; newest first
  (out '())                        ; oldest first
  (len 0)
  (lock (make-mutex :name "chain-radar/sse"))
  thread)

(defvar *subscribers* '())
(defvar *subscribers-lock* (make-mutex :name "chain-radar/subscribers"))

(defun subscriber-count ()
  (with-mutex (*subscribers-lock*) (length *subscribers*)))

(defun subscriber-add (stream)
  (let ((s (make-subscriber stream)))
    (setf (subscriber-thread s)
          (spawn "chain-radar-sse-writer" (lambda () (subscriber-writer s))))
    (with-mutex (*subscribers-lock*) (push s *subscribers*))
    (log* "sse client attached (~d live)" (subscriber-count))
    s))

(defun subscriber-drop (s)
  (setf (subscriber-alive s) nil)
  (with-mutex (*subscribers-lock*) (setf *subscribers* (delete s *subscribers*))))

(defun subq-pop (s)
  "Remove and return the oldest frame.  The caller holds the lock."
  (when (null (subscriber-out s))
    (setf (subscriber-out s) (nreverse (subscriber-in s))
          (subscriber-in s) nil))
  (let ((bytes (pop (subscriber-out s))))
    (when bytes (decf (subscriber-len s)))
    bytes))

(defun subq-push (s bytes)
  "Queue BYTES; past *QUEUE-LIMIT* the oldest frame is dropped."
  (with-mutex ((subscriber-lock s))
    (push bytes (subscriber-in s))
    (incf (subscriber-len s))
    (loop while (> (subscriber-len s) *queue-limit*)
          do (unless (subq-pop s) (return))
             (incf (subscriber-dropped s))
             (sb-ext:atomic-incf *sse-dropped*))))

(defun subscriber-write (s bytes)
  (handler-case
      (progn
        (sb-sys:with-deadline (:seconds 2)
          (write-sequence bytes (subscriber-stream s))
          (finish-output (subscriber-stream s)))
        (incf (subscriber-sent s))
        t)
    (sb-sys:deadline-timeout () nil)
    (error () nil)))

(defun subscriber-writer (s)
  "One thread per client: drain the queue, write, flush.  When the queue is
empty it sleeps 20ms, so a slow client costs latency and never the publisher."
  (loop
    (let ((frames '()))
      (with-mutex ((subscriber-lock s))
        (loop for b = (subq-pop s) while b do (push b frames)))
      (cond
        ((null frames)
         (unless (and *running* (subscriber-alive s)) (return))
         (sleep 0.02))
        (t
         (let ((bytes (if (null (rest frames)) (first frames)
                          (concat-octets (nreverse frames)))))
           (unless (subscriber-write s bytes)
             (setf (subscriber-alive s) nil)
             (return))))))))

(defun broadcast (chunk)
  "CHUNK is a complete SSE frame, e.g. \"id: 1\\ndata: {...}\\n\\n\"."
  (when (plusp (length chunk))
    (let ((bytes (utf8-encode chunk)))
      (dolist (s (with-mutex (*subscribers-lock*) (copy-list *subscribers*)))
        (when (subscriber-alive s) (subq-push s bytes))))))

(defun publish (json &optional unit)
  (broadcast (ring-frame (make-ring-entry (ring-push json unit) json unit))))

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

;;; ---- the browser HUD (hud.html beside this file) ------------------
(defun hud-file ()
  "The HUD page: *HUD-PATH*, $RADAR_HUD, the file beside this source, $PWD."
  (or *hud-path*
      (let ((env (getenv-str "RADAR_HUD")))
        (and env (plusp (length env)) env))
      (and *source-dir* (probe-file (merge-pathnames "hud.html" *source-dir*)))
      (probe-file "hud.html")))

(defun slurp-text (path)
  "The whole file as a string, or NIL if it cannot be read.  Text stays text:
UTF-8 in, UTF-8 out, no byte-length guesswork."
  (handler-case
      (with-open-file (in path :direction :input :element-type 'character
                               :external-format :utf-8)
        (with-output-to-string (out)
          (loop for line = (read-line in nil nil)
                while line
                do (write-string line out)
                   (write-char #\Newline out))))
    (error () nil)))

(defun hud-html ()
  "The HUD page's text, re-read only when its mtime moves.  NIL if absent."
  (let ((file (hud-file)))
    (when file
      (let ((stamp (ignore-errors (file-write-date file))))
        (when stamp
          (if (and *hud-cache* (eql (car *hud-cache*) stamp))
              (values (cdr *hud-cache*) stamp)
              (let ((text (slurp-text file)))
                (when text
                  (setf *hud-cache* (cons stamp text))
                  (values text stamp)))))))))

(defun serve-hud (stream)
  "GET / and /hud.html: the browser HUD, or an honest 404 when it is absent."
  (multiple-value-bind (html stamp) (hud-html)
    (declare (ignore stamp))
    (if html
        (send-response stream "200 OK" "text/html; charset=utf-8" html)
        (send-response stream "404 Not Found" "text/plain"
                       "hud.html not found beside chain-radar.lisp"))))

(defun json-string-of (x)
  (with-output-to-string (s) (json-escape-string x s)))

(defun status-json ()
  (format nil "{\"running\":~a,\"endpoint\":~a,\"mentions\":[~{~a~^,~}],\"subscribed\":~a,\"events\":~d,\"notifications\":~d,\"reconnects\":~d,\"bad_json\":~d,\"sse_clients\":~d,\"sse_dropped\":~d,\"last_event_id\":~d,\"silent_for\":~d}"
          (if *running* "true" "false")
          (json-string-of *endpoint*)
          (mapcar #'json-string-of (mentions-list))
          (if (subscribed-p) "true" "false")
          *events* *notifications* *reconnects* *bad-json* (subscriber-count)
          *sse-dropped* *last-event-id* (silent-for)))

(defun metrics-text ()
  "Prometheus text exposition (version 0.0.4): counters, gauges, one line
per unit.  Scrape it with Caddy, Grafana Agent, or curl in a CronJob."
  (flet ((metric (name type help value &optional labels)
           (format nil "# HELP radar_~a ~a~%# TYPE radar_~a ~a~%radar_~a~@[{~a}~] ~a~%"
                   name help name type name labels value)))
    (with-output-to-string (o)
      (write-string (metric "events_total" "counter"
                            "Classified notifications forwarded to subscribers."
                            *events*) o)
      (dolist (pair '(("infantry" *unit-infantry*) ("armor" *unit-armor*)
                      ("air" *unit-air*)))
        (write-string (metric "events_by_unit_total" "counter"
                              "Forwarded events, split by classification."
                              (symbol-value (second pair))
                              (format nil "unit=\"~a\"" (first pair)))
                      o))
      (write-string (metric "notifications_total" "counter"
                            "WebSocket text messages received, good or bad."
                            *notifications*) o)
      (write-string (metric "reconnects_total" "counter"
                            "Upstream reconnects attempted."
                            *reconnects*) o)
      (write-string (metric "bad_json_total" "counter"
                            "Messages or notifications that failed to parse."
                            *bad-json*) o)
      (write-string (metric "sse_clients" "gauge"
                            "Subscribers attached to /events right now."
                            (subscriber-count)) o)
      (write-string (metric "sse_dropped_total" "counter"
                            "Frames a subscriber lost to its own backpressure."
                            *sse-dropped*) o)
      (write-string (metric "last_event_id" "gauge"
                            "Id of the newest event in the ring."
                            *last-event-id*) o)
      (write-string (metric "silent_seconds" "gauge"
                            "Seconds since the last event, -1 if none yet."
                            (silent-for)) o)
      (write-string (metric "ring_used" "gauge"
                            "Events held for replay (capacity is ring_size)."
                            (ring-used)) o)
      (write-string (metric "running" "gauge"
                            "1 while the radar is serving, else 0."
                            (if (healthy-p) 1 0)) o)
      (write-string (metric "uptime_seconds" "counter"
                            "Seconds since the last start-all."
                            (if (plusp *started-at*)
                                (- (get-universal-time) *started-at*) 0)) o))))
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

(defun http-headers (head)
  "A downcased (name . value) alist from a request head."
  (loop for line in (rest (split-lines head))
        for p = (position #\: line)
        when p
          collect (cons (string-downcase (string-trim '(#\Space #\Tab #\Return)
                                                      (subseq line 0 p)))
                        (string-trim '(#\Space #\Tab #\Return) (subseq line (1+ p))))))

(defun header (headers name)
  (cdr (assoc name headers :test #'string=)))

(defun query-int (target name default)
  "?NAME=42 out of a request target, else DEFAULT."
  (let* ((q (position #\? target))
         (qs (and q (subseq target (1+ q))))
         (hit (and qs (search (concatenate 'string name "=") qs))))
    (if hit
        (or (parse-integer qs :start (+ hit (length name) 1) :junk-allowed t) default)
        default)))

(defun query-param (target name)
  "The raw value of ?NAME=..., or NIL."
  (let* ((q (position #\? target))
         (qs (and q (subseq target (1+ q))))
         (hit (and qs (search (concatenate 'string name "=") qs))))
    (when hit
      (let* ((start (+ hit (length name) 1))
             (end (or (position #\& qs :start start) (length qs))))
        (subseq qs start end)))))

(defun ring-used ()
  (with-mutex (*ring-lock*) (count-if #'identity *ring*)))

(defun silent-for ()
  "Seconds since the last event, or -1 if none since start."
  (if (plusp *last-event-time*) (- (get-universal-time) *last-event-time*) -1))

(defun healthy-p ()
  "Subscribed, and something arrived in the last minute."
  (and *running* (subscribed-p)
       (let ((s (silent-for))) (and (>= s 0) (< s 60)))))

(defun health-json ()
  (format nil "{\"ok\":~a,\"running\":~a,\"subscribed\":~a,\"silent_for\":~d,\"last_event_id\":~d}"
          (if (healthy-p) "true" "false")
          (if *running* "true" "false")
          (if (subscribed-p) "true" "false")
          (silent-for)
          *last-event-id*))


(defun handle-sse (stream &optional last-id)
  (write-sequence
   (utf8-encode (http-head "200 OK"
                           "Content-Type: text/event-stream; charset=utf-8"
                           "Cache-Control: no-cache, no-transform"
                           "Connection: keep-alive"
                           "Access-Control-Allow-Origin: *"
                           "X-Accel-Buffering: no"))
   stream)
  (write-sequence (utf8-encode (format nil "retry: 1500~2%"))
                  stream)
  ;; Catch the client up from the ring before it joins the live list, so a
  ;; replay cannot interleave with a live frame.
  (let ((missed (if last-id (ring-since last-id) (ring-recent *replay-initial*))))
    (when missed
      (log* "replaying ~d event~:p from id ~a" (length missed) (or last-id 0))
      (write-sequence
       (utf8-encode (with-output-to-string (o)
                       (dolist (e missed) (write-string (ring-frame e) o))))
       stream)))
  (finish-output stream)
  (let ((me (subscriber-add stream)))
    (unwind-protect
         ;; Idle loop: the client never speaks, so readability means a
         ;; disconnect (or a pipelined request we ignore).  One-second polls,
         ;; so both STOP-ALL and a vanished browser are noticed promptly.
         (let ((fd (sb-sys:fd-stream-fd stream)))
           (loop while (and *running* (subscriber-alive me))
                 do (handler-case
                        (when (sb-sys:wait-until-fd-usable fd :input 1)
                          (when (eq (read-byte stream nil :eof) :eof)
                            (return)))
                      (error () (return)))))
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
                        (path (if q (subseq target 0 q) target))
                        (headers (http-headers head)))
                   (cond
                     ((null target) nil)
                     ((and (string= method "GET") (string= path "/events"))
                      (let ((last (header headers "last-event-id")))
                        (handle-sse stream (and last (parse-integer last :junk-allowed t)))))
                     ((and (string= method "GET") (string= path "/recent"))
                      (send-response stream "200 OK" "application/json"
                                     (recent-json (query-int target "n" 50)
                                                  (query-param target "unit"))))
                     ((and (string= method "GET") (string= path "/metrics"))
                      (send-response stream "200 OK"
                                     "text/plain; version=0.0.4; charset=utf-8"
                                     (metrics-text)))
                     ((and (string= method "GET") (string= path "/healthz"))
                      (send-response stream (if (healthy-p) "200 OK" "503 Service Unavailable")
                                     "application/json" (health-json)))
                     ((and (string= method "GET") (string= path "/status"))
                      (send-response stream "200 OK" "application/json" (status-json)))
                     ((and (string= method "GET")
                           (member path '("/" "/index.html" "/hud.html") :test #'string=))
                      (serve-hud stream))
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
  ;; WAIT-UNTIL-FD-USABLE first: a bare SOCKET-ACCEPT parks in a syscall that
  ;; neither a closed listener nor a deadline interrupts, and STOP-ALL would
  ;; have to wait for it.  Half a second of poll is free.
  (let ((fd (sb-bsd-sockets:socket-file-descriptor sock)))
    (loop while *running*
          do (handler-case
                 (when (sb-sys:wait-until-fd-usable fd :input 0.5)
                   (let ((client (sb-bsd-sockets:socket-accept sock)))
                     (ignore-errors (setf (sb-bsd-sockets:sockopt-tcp-nodelay client) t))
                     (spawn "chain-radar-sse-client" (lambda () (handle-request client)))))
               (error (e)
                 (unless *running* (return))
                 (log* "accept error: ~a" e)
                 (sleep 0.5))))))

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

(defun start-all (&optional port)
  "Start the radar: subscribe to Solana logs and fan them out as SSE on PORT.
PORT defaults to $RADAR_PORT, then *PORT* (8080); every other knob reads its
RADAR_* variable first (see ENV-CONFIG).  Idempotent -- an already running
radar is stopped first.  Returns PORT."
  (env-config)
  (let ((port (or port *port*)))
    (stop-all)
    (setf *random-state* (sb-ext:seed-random-state t))
    (reset-subscriptions)
    (setf *port* port *events* 0 *notifications* 0
          *reconnects* 0 *bad-json* 0 *pongs* 0 *sse-dropped* 0
          *unit-infantry* 0 *unit-armor* 0 *unit-air* 0
          *started-at* (get-universal-time))
    (ring-init)
    (let ((sock (open-listener port)))
      (setf *listener* sock *running* t)
      (spawn "chain-radar-accept" (lambda () (accept-loop sock)))
      (spawn "chain-radar-heartbeat" #'heartbeat-loop)
      (spawn "chain-radar-client" #'client-loop)
      (log* "radar up: http://127.0.0.1:~d/events  ->  ~a" port *endpoint*)
      port)))

(defun radar-threads ()
  "Every live thread this module owns, except the caller."
  (let ((me sb-thread:*current-thread*))
    (remove-if-not (lambda (th)
                     (and (typep th 'sb-thread:thread)
                          (not (eq th me))
                          (let ((name (sb-thread:thread-name th)))
                            (and name (search "chain-radar" name)))))
                   (sb-thread:list-all-threads))))

(defun stop-all ()
  "Stop every thread and close every socket.  Safe to call when idle, and
safe to call twice: teardown happens even if RUNNING is already NIL.  The
whole join waits at most a few seconds -- a straggler is reported, not
awaited forever."
  (setf *running* nil)
  (let ((tr (current-transport)))
    (when tr
      (set-current-transport nil)
      (ignore-errors (ws-close tr))
      (ignore-errors (transport-close tr))))
  (when *listener*
    (ignore-errors (sb-bsd-sockets:socket-close *listener*))
    (setf *listener* nil))
  ;; Tell the writers first, close second, so none of them is parked in a
  ;; blocking write while we wait for it.
  (let ((subs (with-mutex (*subscribers-lock*)
                (prog1 (copy-list *subscribers*) (setf *subscribers* '())))))
    (dolist (s subs)
      (setf (subscriber-alive s) nil)
      (ignore-errors (close (subscriber-stream s) :abort t))))
  (let ((deadline (+ (get-internal-real-time)
                     (* 5 internal-time-units-per-second))))
    (dolist (th (radar-threads))
      (let ((left (/ (- deadline (get-internal-real-time))
                        internal-time-units-per-second)))
        (when (plusp left)
          (ignore-errors (sb-thread:join-thread th :timeout left :default nil)))))
    (let ((stragglers (radar-threads)))
      (when stragglers
        (log* "stop-all left ~d thread~:p: ~{~a~^, ~}"
              (length stragglers)
              (mapcar (lambda (th) (or (sb-thread:thread-name th) "?")) stragglers)))))
  (reset-subscriptions)
  (log* "radar down")
  (values))

(defun status ()
  "A plist snapshot, for humans and for tests."
  (list :running *running*
        :port *port*
        :endpoint *endpoint*
        :mentions (mentions-list)
        :last-event-id *last-event-id*
        :silent-for (silent-for)
        :sse-dropped *sse-dropped*
        :mention *mention*
        :subscribed (subscribed-p)
        :connected (and (current-transport) t)
        :events *events*
        :notifications *notifications*
        :reconnects *reconnects*
        :pongs *pongs*
        :bad-json *bad-json*
        :sse-clients (subscriber-count)))
