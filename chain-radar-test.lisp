;;;; chain-radar-test.lisp -- assertions that need no network.
;;;;
;;;;   sbcl --script chain-radar-test.lisp      ; exits 1 on the first lie
;;;;
;;;; Everything here is pure: the classifier, the JSON reader and writer, the
;;;; compute-unit parser, the replay ring, the subscriber queue, the HTTP
;;;; header parser and the environment.  Live behaviour is proved by hand
;;;; (see README, "Verified").

(load (merge-pathnames "chain-radar.lisp" *default-pathname-defaults*))

;; sb-ext:defglobal is what the module uses; the tests read and write the
;; same globals through their exported names where they exist.
(in-package #:chain-radar)

(defvar *checks* 0)
(defvar *failures* '())

(defun report (name ok detail)
  (incf *checks*)
  (unless ok
    (push (format nil "~a~@[: ~a~]" name detail) *failures*))
  (format t "~:[FAIL~; ok ~] ~a~@[ -- ~a~]~%" ok name detail))

(defmacro check (name form)
  "ONE assertion; FORM must be true."
  `(handler-case
       (let ((v ,form))
         (report ,name (and v t) nil))
     (error (e) (report ,name nil (format nil "signalled ~a" e)))))

(defmacro check-equal (name form expected)
  `(handler-case
       (let ((v ,form) (e ,expected))
         (report ,name (equal v e)
                 (unless (equal v e) (format nil "got ~s, wanted ~s" v e))))
     (error (x) (report ,name nil (format nil "signalled ~a" x)))))

;;; ---- the classifier -------------------------------------------------

(check-equal "err -> air, blocked" (multiple-value-list (classify t 10)) '("air" t))
(check-equal "at the CU limit stays infantry" (multiple-value-list (classify nil 50000 *armor-cu*))
             '("infantry" nil))
(check-equal "past the CU limit is armor" (multiple-value-list (classify nil (1+ *armor-cu*) *armor-cu*))
             '("armor" nil))
(check-equal "at the depth limit stays infantry" (multiple-value-list (classify nil 25 25))
             '("infantry" nil))
(check-equal "past the depth limit is armor" (multiple-value-list (classify nil 26 25))
             '("armor" nil))
(check-equal "no depth at all is infantry" (multiple-value-list (classify nil nil 25))
             '("infantry" nil))
(check-equal "default limit is *armor-depth*" (multiple-value-list (classify nil 30))
             '("armor" nil))

;;; ---- compute units --------------------------------------------------

(check-equal "cu line parses"
             (compute-units-in "Program TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA consumed 105 of 179897 compute units")
             105)
(check-equal "cu line without the words is nil"
             (compute-units-in "Program log: hello") nil)
(check-equal "cu takes the largest of many"
             (compute-units (vector "Program A consumed 105 of 179897 compute units"
                                     "Program B consumed 232392 of 400000 compute units"
                                     "Program C consumed 38457 of 54506 compute units"))
             232392)
(check-equal "cu of no logs is nil" (compute-units nil) nil)

;;; ---- the notification -> event path ---------------------------------

(defparameter *cu-notification*
  "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"logsNotification\",\"params\":
     {\"result\":{\"context\":{\"slot\":1},\"value\":
        {\"signature\":\"SIG-A\",\"err\":null,\"logs\":
          [\"Program TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA consumed 105 of 179897 compute units\",
           \"Program 263WhUfCxwVGnsmEdABR2pT3iKnEfSREbm8GT6P3rVGF consumed 232392 of 400000 compute units\"]}},
      \"subscription\":0}}")
(defparameter *err-notification*
  "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"logsNotification\",\"params\":
     {\"result\":{\"context\":{\"slot\":1},\"value\":
        {\"signature\":\"SIG-B\",\"err\":{\"InstructionError\":[0,{\"Custom\":1}]},
         \"logs\":[\"Program log: nope\"]}},
      \"subscription\":0}}")

(multiple-value-bind (msg ok) (json-parse *cu-notification*)
  (check "canned notification parses" ok)
  (multiple-value-bind (json unit depth blocked sig mint) (notification->event msg)
    (check-equal "heavy CU -> armor" (list unit depth blocked) '("armor" 232392 nil))
    (check-equal "signature survives" sig "SIG-A")
    (check-equal "single mint is detected" mint *mention*)
    (multiple-value-bind (back ok2) (json-parse json)
      (check "the event is itself valid JSON" (and ok2 (hash-table-p back)))
      (check-equal "event carries four keys plus mint" (hash-table-count back) 5)
      (check-equal "event unit round out" (jget back "unit") "armor")
      (check-equal "event blocked round out" (jget back "blocked") nil))))

(multiple-value-bind (msg ok) (json-parse *err-notification*)
  (check "error notification parses" ok)
  (multiple-value-bind (json unit depth blocked) (notification->event msg)
    (declare (ignore json))
    (check-equal "program error -> air, blocked, depth from lines"
                 (list unit blocked depth) '("air" t 1))))

(search "not a notification" "x")
(check-equal "a non-notification answers NIL"
             (multiple-value-list (notification->event (make-hash-table :test 'equal)))
             '(nil))

;;; ---- the JSON reader survives nonsense ------------------------------

(dolist (bad '("" " " "{" "{\"a\":" "garbage" "{\"a\":1" "tru" "\"unterminated"))
  (check (format nil "malformed ~s answers nil, does not throw" bad)
         (multiple-value-bind (v ok) (json-parse bad)
           (declare (ignore v))
           (not ok))))

(multiple-value-bind (v ok) (json-parse "{\"a\":{\"b\":[1,2,\"x\"]}}")
  (check "nested JSON parses" ok)
  (check "nested lookup" (equalp (jget (jget v "a") "b") #(1 2 "x"))))

;;; ---- escaping round trip -------------------------------------------

(let ((nasty "a\"b\\c
d"))
  (multiple-value-bind (back ok) (json-parse (event-json nasty "infantry" 3 nil "MINT"))
    (check "an escaped signature round-trips"
           (and ok (string= (jget back "sig") nasty)))))

(check-equal "json-render spells booleans in JSON"
             (with-output-to-string (o)
               (let ((h (make-hash-table :test 'equal)))
                 (setf (gethash "yes" h) t (gethash "no" h) nil)
                 (json-render h o)))
             "{\"yes\":true,\"no\":false}")

;;; ---- the replay ring ------------------------------------------------

(let ((*ring-size* 4))
  (ring-init)
  (loop for i from 1 to 6
        do (ring-push (format nil "{\"n\":~d,\"unit\":\"~a\"}" i
                              (if (evenp i) "armor" "air"))
                      (if (evenp i) "armor" "air")))
  (check-equal "ring-since returns only what is newer"
               (mapcar #'ring-entry-id (ring-since 3)) '(4 5 6))
  (check-equal "ring-since ignores the far past"
               (length (ring-since 0)) 4)
  (check-equal "ring-recent is a tail" (mapcar #'ring-entry-id (ring-recent 2)) '(5 6))
  (check "ssE frame carries the id"
         (let ((f (ring-frame (car (ring-recent 1)))))
           (and (search "id: 6" f) (search "data: {\"n\":6,\"unit\":\"armor\"}" f))))
  (check "recent-json is valid JSON with ids"
         (multiple-value-bind (v ok) (json-parse (recent-json 2))
           (and ok (= (length (jget v "events")) 2))))
  (check-equal "recent?unit= keeps one classification"
               (mapcar (lambda (e) (gethash "n" e))
                       (coerce (jget (json-parse (recent-json 10 "armor")) "events")
                               'list))
               '(4 6))
  (check-equal "recent?unit= is case-insensitive"
               (length (jget (json-parse (recent-json 10 "ARMOR")) "events")) 2)
  (check-equal "n counts the filtered events, not the tail"
               (mapcar (lambda (e) (gethash "n" e))
                       (coerce (jget (json-parse (recent-json 1 "air")) "events") 'list))
               '(5))
  (check-equal "recent?unit=unknown is empty, not an error"
               (length (jget (json-parse (recent-json 10 "tank")) "events")) 0))
(ring-init)

;;; ---- /metrics -------------------------------------------------------

;; the counters are global lexical variables (SB-EXT:DEFGLOBAL), so they are
;; assigned, not LET-bound; the process exits when this file is done.
(let ((m (progn (setf *events* 7 *unit-armor* 3 *unit-air* 2 *unit-infantry* 2
                      *notifications* 9 *bad-json* 1 *sse-dropped* 0
                      *last-event-id* 7
                      *started-at* (- (get-universal-time) 30))
                 (metrics-text))))
    (check "metrics name every counter with its type"
           (every (lambda (n) (search (format nil "# TYPE radar_~a " n) m))
                  '("events_total" "reconnects_total" "bad_json_total"
                    "sse_clients" "uptime_seconds")))
    (check "unit counters carry a label"
           (and (search "radar_events_by_unit_total{unit=\"armor\"} 3" m)
                (search "radar_events_by_unit_total{unit=\"air\"} 2" m)))
    (check "no line is malformed"
           (every (lambda (line)
                    (or (eql 0 (length line))
                        (eql (char line 0) #\#)
                        (find #\Space line)))
                  (split-lines m)))
    (check "uptime is a number of seconds"
           (search "radar_uptime_seconds 30" m))
    (check "silence of -1 is published as -1"
           (search "radar_silent_seconds -1" m)))

;;; ---- the subscriber queue drops the oldest, never the publisher ----

(let ((*queue-limit* 3))
  (let ((s (make-subscriber nil)))
    (dotimes (i 5) (subq-push s (make-array 1 :element-type '(unsigned-byte 8) :initial-element (1+ i))))
    (check-equal "queue never grows past the limit" (subscriber-len s) 3)
    (check-equal "the oldest frames were the ones dropped" (subscriber-dropped s) 2)
    (check-equal "dequeue is oldest-first" (aref (subq-pop s) 0) 3)))

;;; ---- HTTP parsing ---------------------------------------------------

(let* ((head "GET /recent?n=7 HTTP/1.1
Host: localhost:8080
Last-Event-ID: 41
")
       (headers (http-headers head)))
  (check-equal "header lookup is case- and space-insensitive"
               (header headers "last-event-id") "41")
  (check-equal "query-int reads the parameter" (query-int "/recent?n=7" "n" 50) 7)
  (check-equal "query-int falls back" (query-int "/recent" "n" 50) 50)
  (check-equal "query-param reads a word, not a number"
               (query-param "/recent?n=7&unit=armor" "unit") "armor")
  (check-equal "query-param stops at the next parameter"
               (query-param "/recent?unit=armor&n=7" "unit") "armor")
  (check-equal "query-param answers NIL when absent"
               (query-param "/recent?n=7" "unit") nil)
  ;; the HUD page: served from disk, cached by mtime, absent means 404
  (check "hud.html is found beside chain-radar.lisp"
         (let ((f (hud-file))) (and f (probe-file f))))
  (check "the HUD page is HTML with a stream and a canvas"
         (let ((html (hud-html)))
           (and html
                (search "<canvas" html)
                (search "new EventSource(" html)
                (search "requestAnimationFrame" html)
                (search "MAX_PEOPLE = 250" html))))
  (check "the HUD page loads nothing from the network"
         ;; the only URL it may mention is the local radar it streams from
         (let ((html (hud-html)))
           (and html
                (null (search "https://" html))
                (null (search "//cdn" html))
                (null (search "<script src" html))
                (null (search "<link " html))
                (null (search "@import" html))
                (null (search "fonts.googleapis" html)))))
  (check "a missing HUD page is NIL, not an error"
         (let ((*hud-path* "/nonexistent/hud.html"))
           (null (hud-html))))
  (check "the HUD cache is keyed by mtime"
         (let ((*hud-path* (hud-file)))
           (hud-html)
           (and *hud-cache* (integerp (car *hud-cache*)) (stringp (cdr *hud-cache*)))))
  (check-equal "the first line splits into method and path"
               (subseq (split-words (first (split-lines head))) 0 2)
               '("GET" "/recent?n=7")))

;;; ---- mints ---------------------------------------------------------

(let ((*mention* "AAA") (*mentions* nil))
  (check-equal "one mint is the default"
               (detect-mint (vector "Program BBB invoke")) "AAA"))
(let ((*mentions* '("AAA" "BBB")))
  (check-equal "a mint named in the logs wins"
               (detect-mint (vector "Program BBB invoke")) "BBB")
  (check-equal "several mints, none named: first"
               (detect-mint (vector "Program CCC invoke")) "AAA")
  (check "one request per mint, one address each"
         (let ((a (subscribe-request 1 "AAA"))
               (b (subscribe-request 2 "BBB")))
           (and (search "\"id\":1" a)
                (search "\"mentions\":[\"AAA\"]" a)
                (search "\"id\":2" b)
                (search "\"mentions\":[\"BBB\"]" b)
                (search "logsSubscribe" a)))))

;;; ---- environment ----------------------------------------------------

(let ((*env-overrides* '(("RADAR_ARMOR_CU" . "4242")
                            ("RADAR_PORT" . "9099")
                            ("RADAR_MENTIONS" . "M1, M2")
                            ("RADAR_VERBOSE" . "0")
                            ("RADAR_RING_SIZE" . "64"))))
  (env-config)
  (check-equal "RADAR_ARMOR_CU is applied" *armor-cu* 4242)
  (check-equal "RADAR_PORT is applied" *port* 9099)
  (check-equal "RADAR_MENTIONS splits and trims" (mentions-list) '("M1" "M2"))
  (check-equal "RADAR_RING_SIZE is applied" *ring-size* 64)
  (check-equal "RADAR_VERBOSE=0 means quiet" *verbose* nil)
  (let ((*env-overrides* nil))
    (env-config)
    (check-equal "an empty environment changes nothing" *armor-cu* 4242)))

;;; ---- verdict --------------------------------------------------------

(format t "~%~d checks, ~d failed~%" *checks* (length *failures*))
(dolist (f (reverse *failures*)) (format t "  - ~a~%" f))
(sb-ext:exit :code (if *failures* 1 0))
