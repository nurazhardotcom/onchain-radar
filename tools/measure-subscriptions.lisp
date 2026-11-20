;;; measure-subscriptions.lisp -- is blockSubscribe worth it?
;;;
;;;   sbcl --script tools/measure-subscriptions.lisp [seconds]
;;;
;;; Opens two WebSocket connections, one per method, and counts what actually
;;; arrives on the same mention filter.  Nothing is classified or published;
;;; this measures the upstream, so the answer is not a guess.
(load (merge-pathnames "../chain-radar.lisp" *load-truename*))

(in-package #:chain-radar)

(defun request-for (method id)
  (with-output-to-string (s)
    (format s "{\"jsonrpc\":\"2.0\",\"id\":~d,\"method\":\"~a\",\"params\":[" id method)
    ;; the two methods name the same idea differently: logsSubscribe takes
    ;; "mentions", blockSubscribe takes "mentionsAccountOrProgram"
    (if (string= method "blockSubscribe")
        (progn (write-string "{\"mentionsAccountOrProgram\":" s)
               (json-escape-string (first (mentions-list)) s)
               (write-char #\} s))
        (progn (format s "{\"mentions\":[")
               (loop for m in (mentions-list) for first = t then nil
                     do (unless first (write-char #\, s))
                        (json-escape-string m s))
               (write-string "]}" s)))
    (if (string= method "blockSubscribe")
        (format s ",{\"commitment\":\"~a\",\"encoding\":\"json\",\"transactionDetails\":\"full\",\"showRewards\":false,\"maxSupportedTransactionVersion\":0}]}"
                *commitment*)
        (format s ",{\"commitment\":\"~a\"}]}" *commitment*))))

(defun measure (method seconds)
  "Return (values frames bytes notifications errors seconds)."
  (let* ((tr (ws-open *endpoint*))
         (start (get-universal-time))
         (frames 0) (bytes 0) (notes 0) (errors 0))
    (unwind-protect
         (progn
           (transport-write tr (ws-encode-frame (request-for method 1)))
           (loop
             (when (>= (- (get-universal-time) start) seconds) (return))
             (let ((frame (ws-read-frame tr :idle 1 :rest-timeout 45)))
               (cond ((eq frame :idle) nil)
                     ((or (eq frame :eof) (eq frame :stall)) (return))
                     ;; only text frames carry JSON; pings and pongs are noise here
                     ((= 1 (getf frame :op))
                      (let ((payload (getf frame :payload)))
                        (incf frames)
                        (incf bytes (length payload))
                        (multiple-value-bind (msg ok) (json-parse (utf8-decode payload))
                          (when ok
                            (when (string= (jget msg "method") "logsNotification")
                              (incf notes))
                            (when (jget msg "error")
                              (incf errors)
                              (format t "~&  rpc: ~a~%"
                                      (json-brief (jget msg "error")))))))))))
           (values frames bytes notes errors (- (get-universal-time) start)))
      (ignore-errors (ws-close tr)))))

(let* ((seconds (or (ignore-errors
                            (parse-integer (or (second sb-ext:*posix-argv*) "")
                                           :junk-allowed t))
                     15))
       (label (format nil "~a, ~ds, mentions ~a" *endpoint* seconds (mentions-list))))
  (format t "~&~a~%" label)
  (format t "~&~12a ~8a ~10a ~9a ~7a~%" "method" "frames" "bytes" "kB/s" "notes")
  (dolist (method '("logsSubscribe" "blockSubscribe"))
    (multiple-value-bind (frames bytes notes errors secs)
        (handler-case (measure method seconds)
          (error (e) (format t "~&~12a failed: ~a~%" method e) (values nil nil nil nil nil)))
      (when frames
        (when (plusp errors) (format t "~&  (~d RPC errors)~%" errors))
        (format t "~&~12a ~8d ~10d ~9,1f ~7d~%"
                method frames bytes
                (if (plusp secs) (/ bytes 1024.0 secs) 0.0)
                notes)))))

