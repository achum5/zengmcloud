;; EACH MOVE HE MIGHT MAKE, SCORED TWO AT A TIME (see scoreSums.ts, which has
;; every one of these written plainly too: for a browser without these, and to
;; check them by - the same bits). Everything a move is scored by is worked out
;; over all K of them (K even), two lanes of float64 at a time, every step
;; rounded as a script's own numbers are: a distance is sameMath.ts's hypot
;; (the root of 1 and the square of the lesser over the greater, times the
;; greater), an exp its exp.
;;
;; Byte addresses into the one memory: the moves (K rows of 8 float32: x and y
;; at each tenth, in the frame of the man making it; `at` that of the first
;; move's place at the tenth looked at), and rows of K float64 - the scores
;; (l), and what goes into them. A move's place on the floor: x0 y0 and the
;; way he is turned (c, s).
;; Assembled by wabt's wat2wasm (SIMD on), into score.wasm.ts.
(module
  (memory (export "mem") 1)
  (func (export "grow") (param $pages i32)
    (drop (memory.grow (local.get $pages))))

  ;; l = lg / temp + pairs (lg float32).
  (func (export "net") (param $K i32) (param $l i32) (param $lg i32)
    (param $pairs i32) (param $temp f64)
    (local $end i32) (local $T v128)
    (local.set $T (f64x2.splat (local.get $temp)))
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (loop $k
      (v128.store (local.get $l)
        (f64x2.add
          (f64x2.div (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $lg)))
            (local.get $T))
          (v128.load (local.get $pairs))))
      (local.set $lg (i32.add (local.get $lg) (i32.const 8)))
      (local.set $pairs (i32.add (local.get $pairs) (i32.const 16)))
      (br_if $k (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 16))) (local.get $end)))))

  ;; Off ux uy by more than `free` (a hundred of each, squared: free2) in the
  ;; first tenth: over it squared, over `var`, off its score.
  (func (export "accel") (param $K i32) (param $at i32) (param $l i32)
    (param $ux f64) (param $uy f64) (param $free2 f64) (param $free f64)
    (param $var f64)
    (local $end i32) (local $p v128) (local $q v128) (local $mx v128)
    (local $my v128) (local $e v128) (local $o v128)
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (loop $k
      (local.set $p (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $at))))
      (local.set $q (f64x2.promote_low_f32x4 (v128.load64_zero offset=32 (local.get $at))))
      (local.set $mx (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
        (local.get $p) (local.get $q)))
      (local.set $my (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
        (local.get $p) (local.get $q)))
      (local.set $mx (f64x2.mul
        (f64x2.sub (local.get $mx) (f64x2.splat (local.get $ux)))
        (f64x2.splat (f64.const 100))))
      (local.set $my (f64x2.mul
        (f64x2.sub (local.get $my) (f64x2.splat (local.get $uy)))
        (f64x2.splat (f64.const 100))))
      (local.set $e (f64x2.add (f64x2.mul (local.get $mx) (local.get $mx))
        (f64x2.mul (local.get $my) (local.get $my))))
      (local.set $o (f64x2.sub (f64x2.sqrt (local.get $e))
        (f64x2.splat (local.get $free))))
      (v128.store (local.get $l)
        (f64x2.sub (v128.load (local.get $l))
          (v128.and
            (f64x2.div (f64x2.mul (local.get $o) (local.get $o))
              (f64x2.splat (local.get $var)))
            (f64x2.gt (local.get $e) (f64x2.splat (local.get $free2))))))
      (local.set $at (i32.add (local.get $at) (i32.const 64)))
      (br_if $k (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 16))) (local.get $end)))))

  ;; How far his place then is from x y, kept no nearer than a and no farther
  ;; than b: out of that by `miss`, w miss miss / g off its score.
  (func (export "band") (param $K i32) (param $at i32) (param $l i32)
    (param $x0 f64) (param $y0 f64) (param $c f64) (param $s f64)
    (param $x f64) (param $y f64) (param $a f64) (param $b f64) (param $w f64)
    (param $g f64)
    (local $end i32) (local $p v128) (local $q v128) (local $mx v128)
    (local $my v128) (local $ax v128) (local $ay v128) (local $m v128)
    (local $n v128) (local $e v128) (local $X0 v128) (local $Y0 v128) (local $C v128) (local $S v128)
    (local.set $X0 (f64x2.splat (local.get $x0)))
    (local.set $Y0 (f64x2.splat (local.get $y0)))
    (local.set $C (f64x2.splat (local.get $c)))
    (local.set $S (f64x2.splat (local.get $s)))
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (loop $k
      (local.set $p (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $at))))
      (local.set $q (f64x2.promote_low_f32x4 (v128.load64_zero offset=32 (local.get $at))))
      (local.set $mx (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
        (local.get $p) (local.get $q)))
      (local.set $my (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
        (local.get $p) (local.get $q)))
      (local.set $ax (f64x2.abs (f64x2.sub (f64x2.sub
        (f64x2.add (local.get $X0) (f64x2.mul (local.get $mx) (local.get $C)))
        (f64x2.mul (local.get $my) (local.get $S)))
        (f64x2.splat (local.get $x)))))
      (local.set $ay (f64x2.abs (f64x2.sub (f64x2.add
        (f64x2.add (local.get $Y0) (f64x2.mul (local.get $mx) (local.get $S)))
        (f64x2.mul (local.get $my) (local.get $C)))
        (f64x2.splat (local.get $y)))))
      (local.set $m (f64x2.pmax (local.get $ax) (local.get $ay)))
      (local.set $n (f64x2.div (f64x2.pmin (local.get $ax) (local.get $ay))
        (local.get $m)))
      (local.set $e (v128.andnot
        (f64x2.mul
          (f64x2.sqrt (f64x2.add (f64x2.splat (f64.const 1))
            (f64x2.mul (local.get $n) (local.get $n))))
          (local.get $m))
        (f64x2.eq (local.get $m) (f64x2.splat (f64.const 0)))))
      (local.set $m (f64x2.pmax
        (f64x2.pmax (f64x2.splat (f64.const 0))
          (f64x2.sub (local.get $e) (f64x2.splat (local.get $b))))
        (f64x2.sub (f64x2.splat (local.get $a)) (local.get $e))))
      (v128.store (local.get $l)
        (f64x2.sub (v128.load (local.get $l))
          (f64x2.div
            (f64x2.mul (f64x2.mul (f64x2.splat (local.get $w)) (local.get $m))
              (local.get $m))
            (f64x2.splat (local.get $g)))))
      (local.set $at (i32.add (local.get $at) (i32.const 64)))
      (br_if $k (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 16))) (local.get $end)))))

  ;; At each of the first n tenths, no farther from x y than that tenth's in
  ;; the row at `most` (float64): the most he is over any, squared, over g, off
  ;; its score.
  (func (export "within") (param $K i32) (param $at i32) (param $l i32)
    (param $x0 f64) (param $y0 f64) (param $c f64) (param $s f64)
    (param $x f64) (param $y f64) (param $nd i32) (param $most i32)
    (param $g f64)
    (local $end i32) (local $p v128) (local $q v128) (local $mx v128)
    (local $my v128) (local $ax v128) (local $ay v128) (local $m v128)
    (local $n v128) (local $e v128) (local $miss v128) (local $d i32)
    (local $from i32) (local $to i32) (local $row i32) (local $X0 v128) (local $Y0 v128) (local $C v128) (local $S v128)
    (local.set $X0 (f64x2.splat (local.get $x0)))
    (local.set $Y0 (f64x2.splat (local.get $y0)))
    (local.set $C (f64x2.splat (local.get $c)))
    (local.set $S (f64x2.splat (local.get $s)))
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (local.set $to (i32.add (local.get $most) (i32.shl (local.get $nd) (i32.const 3))))
    (loop $k
      (local.set $miss (f64x2.splat (f64.const 0)))
      (local.set $from (local.get $at))
      (local.set $row (local.get $most))
      (block $done
        (loop $d
          (br_if $done (i32.ge_u (local.get $row) (local.get $to)))
      (local.set $p (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $at))))
      (local.set $q (f64x2.promote_low_f32x4 (v128.load64_zero offset=32 (local.get $at))))
      (local.set $mx (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
        (local.get $p) (local.get $q)))
      (local.set $my (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
        (local.get $p) (local.get $q)))
      (local.set $ax (f64x2.abs (f64x2.sub (f64x2.sub
        (f64x2.add (local.get $X0) (f64x2.mul (local.get $mx) (local.get $C)))
        (f64x2.mul (local.get $my) (local.get $S)))
        (f64x2.splat (local.get $x)))))
      (local.set $ay (f64x2.abs (f64x2.sub (f64x2.add
        (f64x2.add (local.get $Y0) (f64x2.mul (local.get $mx) (local.get $S)))
        (f64x2.mul (local.get $my) (local.get $C)))
        (f64x2.splat (local.get $y)))))
      (local.set $m (f64x2.pmax (local.get $ax) (local.get $ay)))
      (local.set $n (f64x2.div (f64x2.pmin (local.get $ax) (local.get $ay))
        (local.get $m)))
      (local.set $e (v128.andnot
        (f64x2.mul
          (f64x2.sqrt (f64x2.add (f64x2.splat (f64.const 1))
            (f64x2.mul (local.get $n) (local.get $n))))
          (local.get $m))
        (f64x2.eq (local.get $m) (f64x2.splat (f64.const 0)))))
          (local.set $miss (f64x2.pmax (local.get $miss)
            (f64x2.sub (local.get $e) (v128.load64_splat (local.get $row)))))
          (local.set $at (i32.add (local.get $at) (i32.const 8)))
          (local.set $row (i32.add (local.get $row) (i32.const 8)))
          (br $d)))
      (v128.store (local.get $l)
        (f64x2.sub (v128.load (local.get $l))
          (f64x2.div (f64x2.mul (local.get $miss) (local.get $miss))
            (f64x2.splat (local.get $g)))))
      (local.set $at (i32.add (local.get $from) (i32.const 64)))
      (br_if $k (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 16))) (local.get $end)))))

  ;; Held where he is by `keep`, and out of the way of the men (near2, how near
  ;; one he comes, squared) and the ball (ball2): under `gap`, by how far.
  (func (export "near") (param $K i32) (param $l i32) (param $keep i32)
    (param $near2 i32) (param $ball2 i32) (param $w f64) (param $g f64)
    (param $gap2 f64) (param $gap f64) (param $var f64)
    (param $bgap2 f64) (param $bgap f64) (param $bvar f64)
    (local $end i32) (local $s v128) (local $v v128) (local $o v128)
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (loop $k
      (local.set $v (v128.load (local.get $keep)))
      (local.set $s (f64x2.sub (v128.load (local.get $l))
        (v128.and
          (f64x2.div
            (f64x2.mul (f64x2.mul (f64x2.splat (local.get $w)) (local.get $v))
              (local.get $v))
            (f64x2.splat (local.get $g)))
          (f64x2.gt (local.get $v) (f64x2.splat (f64.const 0))))))
      (local.set $v (v128.load (local.get $near2)))
      (local.set $o (f64x2.sub (f64x2.splat (local.get $gap))
        (f64x2.sqrt (local.get $v))))
      (local.set $s (f64x2.sub (local.get $s)
        (v128.and
          (f64x2.div (f64x2.mul (local.get $o) (local.get $o))
            (f64x2.splat (local.get $var)))
          (f64x2.lt (local.get $v) (f64x2.splat (local.get $gap2))))))
      (local.set $v (v128.load (local.get $ball2)))
      (local.set $o (f64x2.sub (f64x2.splat (local.get $bgap))
        (f64x2.sqrt (local.get $v))))
      (v128.store (local.get $l) (f64x2.sub (local.get $s)
        (v128.and
          (f64x2.div (f64x2.mul (local.get $o) (local.get $o))
            (f64x2.splat (local.get $bvar)))
          (f64x2.lt (local.get $v) (f64x2.splat (local.get $bgap2))))))
      (local.set $keep (i32.add (local.get $keep) (i32.const 16)))
      (local.set $near2 (i32.add (local.get $near2) (i32.const 16)))
      (local.set $ball2 (i32.add (local.get $ball2) (i32.const 16)))
      (br_if $k (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 16))) (local.get $end)))))

  ;; On the floor at the end of it (`at` the tenth before its last), with the
  ;; ground he needs to stop in: `stop` times the square of how fast he ends it.
  (func (export "bounds") (param $K i32) (param $at i32) (param $l i32)
    (param $x0 f64) (param $y0 f64) (param $c f64) (param $s f64)
    (param $stop f64)
    (local $end i32) (local $p v128) (local $q v128) (local $mx v128)
    (local $my v128) (local $vx v128) (local $vy v128) (local $px v128)
    (local $py v128) (local $w v128) (local $X0 v128) (local $Y0 v128) (local $C v128) (local $S v128)
    (local.set $X0 (f64x2.splat (local.get $x0)))
    (local.set $Y0 (f64x2.splat (local.get $y0)))
    (local.set $C (f64x2.splat (local.get $c)))
    (local.set $S (f64x2.splat (local.get $s)))
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (loop $k
      (local.set $p (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $at))))
      (local.set $q (f64x2.promote_low_f32x4 (v128.load64_zero offset=32 (local.get $at))))
      (local.set $mx (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
        (local.get $p) (local.get $q)))
      (local.set $my (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
        (local.get $p) (local.get $q)))
      (local.set $vx (local.get $mx))
      (local.set $vy (local.get $my))
      (local.set $at (i32.add (local.get $at) (i32.const 8)))
      (local.set $p (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $at))))
      (local.set $q (f64x2.promote_low_f32x4 (v128.load64_zero offset=32 (local.get $at))))
      (local.set $mx (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
        (local.get $p) (local.get $q)))
      (local.set $my (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
        (local.get $p) (local.get $q)))
      (local.set $vx (f64x2.sub (local.get $mx) (local.get $vx)))
      (local.set $vy (f64x2.sub (local.get $my) (local.get $vy)))
      (local.set $w (f64x2.pmin (f64x2.splat (f64.const 0))
        (f64x2.sub (f64x2.mul (local.get $vx) (local.get $C))
          (f64x2.mul (local.get $vy) (local.get $S)))))
      (local.set $px (f64x2.sub (f64x2.sub
        (f64x2.add (local.get $X0) (f64x2.mul (local.get $mx) (local.get $C)))
        (f64x2.mul (local.get $my) (local.get $S)))
        (f64x2.mul (f64x2.mul (f64x2.splat (local.get $stop)) (local.get $w))
          (local.get $w))))
      (local.set $w (f64x2.add (f64x2.mul (local.get $vx) (local.get $S))
        (f64x2.mul (local.get $vy) (local.get $C))))
      (local.set $py (f64x2.add (f64x2.add
        (f64x2.add (local.get $Y0) (f64x2.mul (local.get $mx) (local.get $S)))
        (f64x2.mul (local.get $my) (local.get $C)))
        (f64x2.mul (f64x2.mul (f64x2.splat (local.get $stop)) (local.get $w))
          (f64x2.abs (local.get $w)))))
      (local.set $w (f64x2.add
        (f64x2.pmax (f64x2.splat (f64.const 0))
          (f64x2.sub (f64x2.splat (f64.const 0.3))
            (f64x2.pmin (local.get $py)
              (f64x2.sub (f64x2.splat (f64.const 50)) (local.get $py)))))
        (f64x2.pmax (f64x2.splat (f64.const 0))
          (f64x2.sub (f64x2.splat (f64.const 0.3)) (local.get $px)))))
      (v128.store (local.get $l)
        (f64x2.sub (v128.load (local.get $l))
          (f64x2.div (f64x2.mul (local.get $w) (local.get $w))
            (f64x2.splat (f64.const 0.125)))))
      (local.set $at (i32.add (local.get $at) (i32.const 56)))
      (br_if $k (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 16))) (local.get $end)))))

  ;; In one part of the floor still: x from x1 to x2, off the middle of it
  ;; (`mid`) from b1 to b2, y from y1 up to y2. By how far inside it he is, up
  ;; to `edge`, w off its pairs.
  (func (export "zone") (param $K i32) (param $at i32) (param $pairs i32)
    (param $x0 f64) (param $y0 f64) (param $c f64) (param $s f64)
    (param $x1 f64) (param $x2 f64) (param $mid f64) (param $b1 f64)
    (param $b2 f64) (param $y1 f64) (param $y2 f64) (param $edge f64)
    (param $w f64)
    (local $end i32) (local $p v128) (local $q v128) (local $mx v128)
    (local $my v128) (local $x v128) (local $y v128) (local $o v128) (local $X0 v128) (local $Y0 v128) (local $C v128) (local $S v128)
    (local.set $X0 (f64x2.splat (local.get $x0)))
    (local.set $Y0 (f64x2.splat (local.get $y0)))
    (local.set $C (f64x2.splat (local.get $c)))
    (local.set $S (f64x2.splat (local.get $s)))
    (local.set $end (i32.add (local.get $pairs) (i32.shl (local.get $K) (i32.const 3))))
    (loop $k
      (local.set $p (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $at))))
      (local.set $q (f64x2.promote_low_f32x4 (v128.load64_zero offset=32 (local.get $at))))
      (local.set $mx (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
        (local.get $p) (local.get $q)))
      (local.set $my (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
        (local.get $p) (local.get $q)))
      (local.set $x (f64x2.sub
        (f64x2.add (local.get $X0) (f64x2.mul (local.get $mx) (local.get $C)))
        (f64x2.mul (local.get $my) (local.get $S))))
      (local.set $y (f64x2.add
        (f64x2.add (local.get $Y0) (f64x2.mul (local.get $mx) (local.get $S)))
        (f64x2.mul (local.get $my) (local.get $C))))
      (local.set $o (f64x2.abs (f64x2.sub (local.get $y)
        (f64x2.splat (local.get $mid)))))
      (local.set $o (f64x2.pmin (f64x2.splat (f64.const 1))
        (f64x2.div
          (f64x2.pmin
            (f64x2.pmin
              (f64x2.sub (local.get $x) (f64x2.splat (local.get $x1)))
              (f64x2.sub (f64x2.splat (local.get $x2)) (local.get $x)))
            (f64x2.pmin
              (f64x2.sub (local.get $o) (f64x2.splat (local.get $b1)))
              (f64x2.sub (f64x2.splat (local.get $b2)) (local.get $o))))
          (f64x2.splat (local.get $edge)))))
      (v128.store (local.get $pairs)
        (f64x2.sub (v128.load (local.get $pairs))
          (v128.and
            (f64x2.mul (f64x2.splat (local.get $w)) (local.get $o))
            (v128.and
              (f64x2.gt (local.get $o) (f64x2.splat (f64.const 0)))
              (v128.and
                (f64x2.ge (local.get $y) (f64x2.splat (local.get $y1)))
                (f64x2.lt (local.get $y) (f64x2.splat (local.get $y2))))))))
      (local.set $at (i32.add (local.get $at) (i32.const 64)))
      (br_if $k (i32.lt_u
        (local.tee $pairs (i32.add (local.get $pairs) (i32.const 16)))
        (local.get $end)))))

  ;; Going on as he was: his first two tenths each this near where the rest of
  ;; his last move had him (x1 y1, x2 y2): the farther of them, squared, over
  ;; `var`, off its score.
  (func (export "going") (param $K i32) (param $at i32) (param $l i32)
    (param $x1 f64) (param $y1 f64) (param $x2 f64) (param $y2 f64)
    (param $var f64)
    (local $end i32) (local $a v128) (local $b v128) (local $c v128)
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (loop $k
      (local.set $a (f64x2.sub
        (f64x2.promote_low_f32x4 (v128.load64_zero (local.get $at)))
        (f64x2.replace_lane 1 (f64x2.splat (local.get $x1)) (local.get $y1))))
      (local.set $b (f64x2.sub
        (f64x2.promote_low_f32x4 (v128.load64_zero offset=32 (local.get $at)))
        (f64x2.replace_lane 1 (f64x2.splat (local.get $x1)) (local.get $y1))))
      (local.set $a (f64x2.mul (local.get $a) (local.get $a)))
      (local.set $b (f64x2.mul (local.get $b) (local.get $b)))
      (local.set $c (f64x2.add
        (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
          (local.get $a) (local.get $b))
        (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
          (local.get $a) (local.get $b))))
      (local.set $a (f64x2.sub
        (f64x2.promote_low_f32x4 (v128.load64_zero offset=8 (local.get $at)))
        (f64x2.replace_lane 1 (f64x2.splat (local.get $x2)) (local.get $y2))))
      (local.set $b (f64x2.sub
        (f64x2.promote_low_f32x4 (v128.load64_zero offset=40 (local.get $at)))
        (f64x2.replace_lane 1 (f64x2.splat (local.get $x2)) (local.get $y2))))
      (local.set $a (f64x2.mul (local.get $a) (local.get $a)))
      (local.set $b (f64x2.mul (local.get $b) (local.get $b)))
      (local.set $c (f64x2.pmax (local.get $c) (f64x2.add
        (i8x16.shuffle 0 1 2 3 4 5 6 7 16 17 18 19 20 21 22 23
          (local.get $a) (local.get $b))
        (i8x16.shuffle 8 9 10 11 12 13 14 15 24 25 26 27 28 29 30 31
          (local.get $a) (local.get $b)))))
      (v128.store (local.get $l)
        (f64x2.sub (v128.load (local.get $l))
          (f64x2.div (local.get $c) (f64x2.splat (local.get $var)))))
      (local.set $at (i32.add (local.get $at) (i32.const 64)))
      (br_if $k (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 16))) (local.get $end)))))

  ;; The moves that end up near ax ay (in his frame), found by the grid they
  ;; are sorted on: columns c1 to c2 of `start` (n to a column), rows r1 to r2
  ;; of each; the moves in them in `moves`. How near each comes, squared, in
  ;; near2 - if nearer than anything before.
  (func (export "bodies") (param $at i32) (param $near2 i32)
    (param $start i32) (param $moves i32) (param $n i32) (param $c1 i32)
    (param $c2 i32) (param $r1 i32) (param $r2 i32)
    (param $ax f64) (param $ay f64)
    (local $q i32) (local $end i32) (local $k i32) (local $p i32)
    (local $dx f64) (local $dy f64)
    (block $out
      (loop $col
        (br_if $out (i32.gt_s (local.get $c1) (local.get $c2)))
        (local.set $p (i32.add (local.get $start)
          (i32.shl (i32.mul (local.get $c1) (local.get $n)) (i32.const 2))))
        (local.set $q (i32.add (local.get $moves) (i32.shl (i32.load
          (i32.add (local.get $p) (i32.shl (local.get $r1) (i32.const 2))))
          (i32.const 2))))
        (local.set $end (i32.add (local.get $moves) (i32.shl (i32.load offset=4
          (i32.add (local.get $p) (i32.shl (local.get $r2) (i32.const 2))))
          (i32.const 2))))
        (block $done
          (loop $l
            (br_if $done (i32.ge_u (local.get $q) (local.get $end)))
            (local.set $k (i32.load (local.get $q)))
            (local.set $p (i32.add (local.get $at)
              (i32.shl (local.get $k) (i32.const 5))))
            (local.set $dx (f64.sub (f64.promote_f32 (f32.load (local.get $p)))
              (local.get $ax)))
            (local.set $dy (f64.sub
              (f64.promote_f32 (f32.load offset=4 (local.get $p)))
              (local.get $ay)))
            (local.set $k (i32.add (local.get $near2)
              (i32.shl (local.get $k) (i32.const 3))))
            (f64.store (local.get $k) (f64.min (f64.load (local.get $k))
              (f64.add (f64.mul (local.get $dx) (local.get $dx))
                (f64.mul (local.get $dy) (local.get $dy)))))
            (local.set $q (i32.add (local.get $q) (i32.const 4)))
            (br $l)))
        (local.set $c1 (i32.add (local.get $c1) (i32.const 1)))
        (br $col))))

  ;; The same moves, the nearer than `max` of them: what the row at `tab` has
  ;; for how near (one number every `step`, eased between; `top` the end of it),
  ;; over `over`, on its pairs.
  (func (export "pairs") (param $at i32) (param $pairs i32)
    (param $start i32) (param $moves i32) (param $n i32) (param $c1 i32)
    (param $c2 i32) (param $r1 i32) (param $r2 i32)
    (param $ax f64) (param $ay f64) (param $max f64) (param $step f64)
    (param $tab i32) (param $top f64) (param $over f64)
    (local $q i32) (local $end i32) (local $k i32) (local $p i32)
    (local $dx f64) (local $dy f64) (local $u f64) (local $b f64)
    (block $out
      (loop $col
        (br_if $out (i32.gt_s (local.get $c1) (local.get $c2)))
        (local.set $p (i32.add (local.get $start)
          (i32.shl (i32.mul (local.get $c1) (local.get $n)) (i32.const 2))))
        (local.set $q (i32.add (local.get $moves) (i32.shl (i32.load
          (i32.add (local.get $p) (i32.shl (local.get $r1) (i32.const 2))))
          (i32.const 2))))
        (local.set $end (i32.add (local.get $moves) (i32.shl (i32.load offset=4
          (i32.add (local.get $p) (i32.shl (local.get $r2) (i32.const 2))))
          (i32.const 2))))
        (block $done
          (loop $l
            (br_if $done (i32.ge_u (local.get $q) (local.get $end)))
            (local.set $k (i32.load (local.get $q)))
            (local.set $q (i32.add (local.get $q) (i32.const 4)))
            (local.set $p (i32.add (local.get $at)
              (i32.shl (local.get $k) (i32.const 5))))
            (local.set $dx (f64.sub (f64.promote_f32 (f32.load (local.get $p)))
              (local.get $ax)))
            (local.set $dy (f64.sub
              (f64.promote_f32 (f32.load offset=4 (local.get $p)))
              (local.get $ay)))
            (local.set $u (f64.sqrt
              (f64.add (f64.mul (local.get $dx) (local.get $dx))
                (f64.mul (local.get $dy) (local.get $dy)))))
            (br_if $l (i32.eqz (f64.lt (local.get $u) (local.get $max))))
            (local.set $u (f64.min (local.get $top)
              (f64.div (local.get $u) (local.get $step))))
            (local.set $b (f64.floor (local.get $u)))
            (local.set $p (i32.add (local.get $tab)
              (i32.shl (i32.trunc_sat_f64_s (local.get $b)) (i32.const 3))))
            (local.set $k (i32.add (local.get $pairs)
              (i32.shl (local.get $k) (i32.const 3))))
            (local.set $dx (f64.load (local.get $p)))
            (f64.store (local.get $k) (f64.add (f64.load (local.get $k))
              (f64.div
                (f64.add (local.get $dx)
                  (f64.mul
                    (f64.sub (f64.load offset=8 (local.get $p)) (local.get $dx))
                    (f64.sub (local.get $u) (local.get $b))))
                (local.get $over))))
            (br $l)))
        (local.set $c1 (i32.add (local.get $c1) (i32.const 1)))
        (br $col))))

  ;; One of them drawn by its score: each as likely as exp(its score less the
  ;; best), none more than 40 under it; `r` (0 to 1) which. Their odds in p.
  (func (export "pick") (param $K i32) (param $l i32) (param $p i32)
    (param $r f64) (result i32)
    (local $end i32) (local $a i32) (local $b i32) (local $M v128)
    (local $m f64) (local $x v128) (local $d v128) (local $k v128)
    (local $hi v128) (local $lo v128) (local $t v128) (local $c v128)
    (local $none v128) (local $sum f64) (local $i i32) (local $o f64)
    (local.set $end (i32.add (local.get $l) (i32.shl (local.get $K) (i32.const 3))))
    (local.set $M (f64x2.splat (f64.const -inf)))
    (local.set $a (local.get $l))
    (loop $k
      (local.set $M (f64x2.max (local.get $M) (v128.load (local.get $a))))
      (br_if $k (i32.lt_u
        (local.tee $a (i32.add (local.get $a) (i32.const 16))) (local.get $end))))
    (local.set $M (f64x2.splat (f64.max (f64x2.extract_lane 0 (local.get $M))
      (f64x2.extract_lane 1 (local.get $M)))))
    (local.set $a (local.get $l))
    (local.set $b (local.get $p))
    (loop $k
      ;; (exp, of a number no more than 0: brought within half of ln 2 of 0 by
      ;; k of them, and by itself - none (k 0) - if it is already.)
      (local.set $d (f64x2.sub (v128.load (local.get $a)) (local.get $M)))
      (local.set $k (v128.and
        (f64x2.trunc (f64x2.sub
          (f64x2.mul (f64x2.splat (f64.const 1.4426950408889634)) (local.get $d))
          (f64x2.splat (f64.const 0.5))))
        (f64x2.lt (local.get $d) (f64x2.splat (f64.const -3.4657359027997264e-1)))))
      (local.set $hi (f64x2.sub (local.get $d)
        (f64x2.mul (local.get $k) (f64x2.splat (f64.const 0.6931471803691238)))))
      (local.set $lo (f64x2.mul (local.get $k)
        (f64x2.splat (f64.const 1.9082149292705877e-10))))
      (local.set $x (f64x2.sub (local.get $hi) (local.get $lo)))
      (local.set $t (f64x2.mul (local.get $x) (local.get $x)))
      (local.set $c (f64x2.sub (local.get $x) (f64x2.mul (local.get $t)
        (f64x2.add (f64x2.splat (f64.const 0.16666666666666602))
        (f64x2.mul (local.get $t)
        (f64x2.add (f64x2.splat (f64.const -0.0027777777777015593))
        (f64x2.mul (local.get $t)
        (f64x2.add (f64x2.splat (f64.const 6.613756321437934e-5))
        (f64x2.mul (local.get $t)
        (f64x2.add (f64x2.splat (f64.const -1.6533902205465252e-6))
        (f64x2.mul (local.get $t)
          (f64x2.splat (f64.const 4.1381367970572385e-8)))))))))))))
      (local.set $none (f64x2.eq (local.get $k) (f64x2.splat (f64.const 0))))
      (local.set $t (f64x2.mul (local.get $x) (local.get $c)))
      (local.set $t (v128.bitselect
        (v128.bitselect
          (f64x2.add (f64x2.splat (f64.const 1)) (local.get $d))
          (f64x2.sub (f64x2.splat (f64.const 1))
            (f64x2.sub
              (f64x2.div (local.get $t)
                (f64x2.sub (local.get $c) (f64x2.splat (f64.const 2))))
              (local.get $x)))
          (f64x2.gt (local.get $d)
            (f64x2.splat (f64.const -3.725290298461914e-9))))
        (f64x2.mul
          (f64x2.sub (f64x2.splat (f64.const 1))
            (f64x2.sub
              (f64x2.sub (local.get $lo)
                (f64x2.div (local.get $t)
                  (f64x2.sub (f64x2.splat (f64.const 2)) (local.get $c))))
              (local.get $hi)))
          (i64x2.shl
            (i64x2.add
              (i64x2.extend_low_i32x4_s
                (i32x4.trunc_sat_f64x2_s_zero (local.get $k)))
              (i64x2.splat (i64.const 1023)))
            (i32.const 52)))
        (local.get $none)))
      (local.set $t (v128.and (local.get $t)
        (f64x2.gt (local.get $d) (f64x2.splat (f64.const -40)))))
      (v128.store (local.get $b) (local.get $t))
      (local.set $sum (f64.add
        (f64.add (local.get $sum) (f64x2.extract_lane 0 (local.get $t)))
        (f64x2.extract_lane 1 (local.get $t))))
      (local.set $b (i32.add (local.get $b) (i32.const 16)))
      (br_if $k (i32.lt_u
        (local.tee $a (i32.add (local.get $a) (i32.const 16))) (local.get $end))))
    (local.set $sum (f64.mul (local.get $r) (local.get $sum)))
    (local.set $b (local.get $p))
    (loop $k
      (local.set $o (f64.load (local.get $b)))
      (local.set $sum (f64.sub (local.get $sum) (local.get $o)))
      (if (i32.and (f64.le (local.get $sum) (f64.const 0))
          (f64.gt (local.get $o) (f64.const 0)))
        (then (return (local.get $i))))
      (local.set $b (i32.add (local.get $b) (i32.const 8)))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 1))) (local.get $K))))
    (loop $k
      (local.set $b (i32.sub (local.get $b) (i32.const 8)))
      (local.set $i (i32.sub (local.get $i) (i32.const 1)))
      (if (f64.gt (f64.load (local.get $b)) (f64.const 0))
        (then (return (local.get $i))))
      (br_if $k (local.get $i)))
    (i32.sub (local.get $K) (i32.const 1))))
