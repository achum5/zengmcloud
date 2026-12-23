;; EACH MOVE HE MIGHT MAKE, SCORED FOUR AT A TIME (see scoreSums.ts, which has
;; every one of these written plainly too: for a browser without these, and to
;; check them by - the same bits). Everything a move is scored by is worked out
;; over all K of them (K a multiple of four), four lanes of float32 at a time,
;; and all he is asked is asked in his own frame (from where he stands, the way
;; he is turned): there a move is where it is as it comes, so how far one
;; takes him from a spot is two take-aways, two squares and a root.
;;
;; Byte addresses into the one memory: the moves' places (`at`: K float32 of x,
;; then K of y, for the tenth looked at; the next tenth's after them), and rows
;; of K float32 - the scores (l), and what goes into them.
;; Assembled by wabt's wat2wasm (SIMD on), into score.wasm.ts.
(module
  (memory (export "mem") 1)
  (func (export "grow") (param $pages i32)
    (drop (memory.grow (local.get $pages))))

  ;; l = lg by `by`, and pairs.
  (func (export "net") (param $K i32) (param $l i32) (param $lg i32)
    (param $pairs i32) (param $by f32)
    (local $i i32)
    (local $BY v128)
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $BY (f32x4.splat (local.get $by)))
    (loop $k
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.add (f32x4.mul (v128.load (i32.add (local.get $lg) (local.get $i))) (local.get $BY))
          (v128.load (i32.add (local.get $pairs) (local.get $i)))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; How far his place then is from x y, kept no nearer than a and no farther
  ;; than b: out of that by `miss`, w miss miss off the row at l.
  (func (export "band") (param $K i32) (param $at i32) (param $l i32)
    (param $x f32) (param $y f32) (param $a f32) (param $b f32) (param $w f32)
    (local $aty i32) (local $i i32) (local $dx v128) (local $dy v128) (local $m v128)
    (local $X v128) (local $Y v128) (local $B v128) (local $A v128)
    (local $W v128) (local $ZERO v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $X (f32x4.splat (local.get $x)))
    (local.set $Y (f32x4.splat (local.get $y)))
    (local.set $B (f32x4.splat (local.get $b)))
    (local.set $A (f32x4.splat (local.get $a)))
    (local.set $W (f32x4.splat (local.get $w)))
    (local.set $ZERO (v128.const f32x4 0 0 0 0))
    (loop $k
      (local.set $dx (f32x4.sub (v128.load (i32.add (local.get $at) (local.get $i)))
        (local.get $X)))
      (local.set $dy (f32x4.sub (v128.load (i32.add (local.get $aty) (local.get $i)))
        (local.get $Y)))
      (local.set $m (f32x4.sqrt (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy)))))
      (local.set $m (f32x4.pmax (local.get $ZERO)
        (f32x4.pmax (f32x4.sub (local.get $m) (local.get $B))
          (f32x4.sub (local.get $A) (local.get $m)))))
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.sub (v128.load (i32.add (local.get $l) (local.get $i)))
          (f32x4.mul (f32x4.mul (local.get $m) (local.get $m)) (local.get $W))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; At each of the first n tenths (`at` the first's), no farther from x y than
  ;; that tenth's in the row at `most`: the most he is over any, squared, by w,
  ;; off its score.
  (func (export "within") (param $K i32) (param $at i32) (param $l i32)
    (param $x f32) (param $y f32) (param $n i32) (param $most i32) (param $w f32)
    (local $i i32) (local $dx v128) (local $dy v128) (local $m v128)
    (local $d i32) (local $p i32) (local $to i32)
    (local $X v128) (local $Y v128) (local $W v128) (local $ZERO v128)
    (local.set $to (i32.add (local.get $most) (i32.shl (local.get $n) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $X (f32x4.splat (local.get $x)))
    (local.set $Y (f32x4.splat (local.get $y)))
    (local.set $W (f32x4.splat (local.get $w)))
    (local.set $ZERO (v128.const f32x4 0 0 0 0))
    (loop $k
      (local.set $m (local.get $ZERO))
      (local.set $d (local.get $most))
      (local.set $p (i32.add (local.get $at) (local.get $i)))
      (loop $d
        (local.set $dx (f32x4.sub (v128.load (local.get $p)) (local.get $X)))
        (local.set $dy (f32x4.sub
          (v128.load (i32.add (local.get $p) (local.get $K))) (local.get $Y)))
        (local.set $m (f32x4.pmax (local.get $m)
          (f32x4.sub (f32x4.sqrt (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy))))
            (v128.load32_splat (local.get $d)))))
        (local.set $p (i32.add (local.get $p) (i32.shl (local.get $K) (i32.const 1))))
        (br_if $d (i32.lt_u
          (local.tee $d (i32.add (local.get $d) (i32.const 4))) (local.get $to))))
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.sub (v128.load (i32.add (local.get $l) (local.get $i)))
          (f32x4.mul (f32x4.mul (local.get $m) (local.get $m)) (local.get $W))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; x by px and y by py, off its score.
  (func (export "lean") (param $K i32) (param $at i32) (param $l i32)
    (param $px f32) (param $py f32)
    (local $aty i32) (local $i i32)
    (local $PX v128) (local $PY v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $PX (f32x4.splat (local.get $px)))
    (local.set $PY (f32x4.splat (local.get $py)))
    (loop $k
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.sub (v128.load (i32.add (local.get $l) (local.get $i)))
          (f32x4.add (f32x4.mul (v128.load (i32.add (local.get $at) (local.get $i))) (local.get $PX))
            (f32x4.mul (v128.load (i32.add (local.get $aty) (local.get $i))) (local.get $PY)))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; The row at `far` by w, on to its score.
  (func (export "legs") (param $K i32) (param $far i32) (param $l i32) (param $w f32)
    (local $i i32)
    (local $W v128)
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $W (f32x4.splat (local.get $w)))
    (loop $k
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.add (v128.load (i32.add (local.get $l) (local.get $i)))
          (f32x4.mul (v128.load (i32.add (local.get $far) (local.get $i))) (local.get $W))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; Out of where he is held (keep) by k: kw k k; nearer a man than gap, the ball
  ;; than bgap (near and ball are squared): by how much, squared, by gw, bw.
  (func (export "near") (param $K i32) (param $l i32) (param $keep i32)
    (param $near i32) (param $ball i32) (param $kw f32) (param $gap f32)
    (param $gw f32) (param $bgap f32) (param $bw f32)
    (local $i i32) (local $m v128) (local $n v128) (local $b v128)
    (local $GAP v128) (local $BGAP v128) (local $KW v128) (local $GW v128)
    (local $BW v128) (local $ZERO v128)
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $GAP (f32x4.splat (local.get $gap)))
    (local.set $BGAP (f32x4.splat (local.get $bgap)))
    (local.set $KW (f32x4.splat (local.get $kw)))
    (local.set $GW (f32x4.splat (local.get $gw)))
    (local.set $BW (f32x4.splat (local.get $bw)))
    (local.set $ZERO (v128.const f32x4 0 0 0 0))
    (loop $k
      (local.set $m (f32x4.pmax (local.get $ZERO)
        (v128.load (i32.add (local.get $keep) (local.get $i)))))
      (local.set $n (f32x4.pmax (local.get $ZERO)
        (f32x4.sub (local.get $GAP)
          (f32x4.sqrt (v128.load (i32.add (local.get $near) (local.get $i)))))))
      (local.set $b (f32x4.pmax (local.get $ZERO)
        (f32x4.sub (local.get $BGAP)
          (f32x4.sqrt (v128.load (i32.add (local.get $ball) (local.get $i)))))))
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.sub (f32x4.sub (f32x4.sub (v128.load (i32.add (local.get $l) (local.get $i)))
          (f32x4.mul (f32x4.mul (local.get $m) (local.get $m)) (local.get $KW)))
          (f32x4.mul (f32x4.mul (local.get $n) (local.get $n)) (local.get $GW)))
          (f32x4.mul (f32x4.mul (local.get $b) (local.get $b)) (local.get $BW))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; No nearer a line than 0.3 ft where it ends (`at` the tenth before the
  ;; last), and the ground he stops in from the pace he ends it at (`stop` of it
  ;; squared) in from there: out of that by e, 8 e e off its score.
  (func (export "bounds") (param $K i32) (param $at i32) (param $l i32)
    (param $x0 f32) (param $y0 f32) (param $c f32) (param $s f32) (param $stop f32)
    (local $aty i32) (local $bt i32) (local $bty i32) (local $i i32) (local $mx v128) (local $my v128)
    (local $vx v128) (local $vy v128) (local $wx v128) (local $wy v128)
    (local $px v128) (local $py v128) (local $e v128)
    (local $C v128) (local $S v128) (local $X0 v128) (local $STOP v128)
    (local $Y0 v128) (local $ZERO v128) (local $LINE v128) (local $WIDE v128)
    (local $EIGHT v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $bt (i32.add (local.get $aty) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $bty (i32.add (local.get $bt) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $C (f32x4.splat (local.get $c)))
    (local.set $S (f32x4.splat (local.get $s)))
    (local.set $X0 (f32x4.splat (local.get $x0)))
    (local.set $STOP (f32x4.splat (local.get $stop)))
    (local.set $Y0 (f32x4.splat (local.get $y0)))
    (local.set $ZERO (v128.const f32x4 0 0 0 0))
    (local.set $LINE (v128.const f32x4 0.3 0.3 0.3 0.3))
    (local.set $WIDE (v128.const f32x4 50 50 50 50))
    (local.set $EIGHT (v128.const f32x4 8 8 8 8))
    (loop $k
      (local.set $mx (v128.load (i32.add (local.get $bt) (local.get $i))))
      (local.set $my (v128.load (i32.add (local.get $bty) (local.get $i))))
      (local.set $vx (f32x4.sub (local.get $mx) (v128.load (i32.add (local.get $at) (local.get $i)))))
      (local.set $vy (f32x4.sub (local.get $my) (v128.load (i32.add (local.get $aty) (local.get $i)))))
      (local.set $wx (f32x4.pmin (local.get $ZERO)
        (f32x4.sub (f32x4.mul (local.get $vx) (local.get $C))
          (f32x4.mul (local.get $vy) (local.get $S)))))
      (local.set $wy (f32x4.add (f32x4.mul (local.get $vx) (local.get $S))
        (f32x4.mul (local.get $vy) (local.get $C))))
      (local.set $px (f32x4.sub
        (f32x4.sub (f32x4.add (local.get $X0)
          (f32x4.mul (local.get $mx) (local.get $C)))
          (f32x4.mul (local.get $my) (local.get $S)))
        (f32x4.mul (f32x4.mul (local.get $wx) (local.get $wx)) (local.get $STOP))))
      (local.set $py (f32x4.add
        (f32x4.add (f32x4.add (local.get $Y0)
          (f32x4.mul (local.get $mx) (local.get $S)))
          (f32x4.mul (local.get $my) (local.get $C)))
        (f32x4.mul (f32x4.mul (local.get $wy) (f32x4.abs (local.get $wy))) (local.get $STOP))))
      (local.set $e (f32x4.add
        (f32x4.pmax (local.get $ZERO)
          (f32x4.sub (local.get $LINE)
            (f32x4.pmin (local.get $py)
              (f32x4.sub (local.get $WIDE) (local.get $py)))))
        (f32x4.pmax (local.get $ZERO)
          (f32x4.sub (local.get $LINE) (local.get $px)))))
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.sub (v128.load (i32.add (local.get $l) (local.get $i)))
          (f32x4.mul (f32x4.mul (local.get $e) (local.get $e))
            (local.get $EIGHT))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; In the part of the floor x1 to x2, off `mid` across it b1 to b2, y1 up to
  ;; y2: by how far inside it (`per` a foot, all of it at 1), w off pairs.
  (func (export "zone") (param $K i32) (param $at i32) (param $pairs i32)
    (param $x0 f32) (param $y0 f32) (param $c f32) (param $s f32)
    (param $x1 f32) (param $x2 f32) (param $mid f32) (param $b1 f32) (param $b2 f32)
    (param $y1 f32) (param $y2 f32) (param $per f32) (param $w f32)
    (local $aty i32) (local $i i32) (local $mx v128) (local $my v128)
    (local $x v128) (local $y v128) (local $o v128) (local $e v128)
    (local $X0 v128) (local $C v128) (local $S v128) (local $Y0 v128)
    (local $MID v128) (local $X1 v128) (local $X2 v128) (local $B1 v128)
    (local $B2 v128) (local $PER v128) (local $W v128) (local $Y1 v128)
    (local $Y2 v128) (local $ZERO v128) (local $ONE v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $X0 (f32x4.splat (local.get $x0)))
    (local.set $C (f32x4.splat (local.get $c)))
    (local.set $S (f32x4.splat (local.get $s)))
    (local.set $Y0 (f32x4.splat (local.get $y0)))
    (local.set $MID (f32x4.splat (local.get $mid)))
    (local.set $X1 (f32x4.splat (local.get $x1)))
    (local.set $X2 (f32x4.splat (local.get $x2)))
    (local.set $B1 (f32x4.splat (local.get $b1)))
    (local.set $B2 (f32x4.splat (local.get $b2)))
    (local.set $PER (f32x4.splat (local.get $per)))
    (local.set $W (f32x4.splat (local.get $w)))
    (local.set $Y1 (f32x4.splat (local.get $y1)))
    (local.set $Y2 (f32x4.splat (local.get $y2)))
    (local.set $ZERO (v128.const f32x4 0 0 0 0))
    (local.set $ONE (v128.const f32x4 1 1 1 1))
    (loop $k
      (local.set $mx (v128.load (i32.add (local.get $at) (local.get $i))))
      (local.set $my (v128.load (i32.add (local.get $aty) (local.get $i))))
      (local.set $x (f32x4.sub (f32x4.add (local.get $X0)
        (f32x4.mul (local.get $mx) (local.get $C)))
        (f32x4.mul (local.get $my) (local.get $S))))
      (local.set $y (f32x4.add (f32x4.add (local.get $Y0)
        (f32x4.mul (local.get $mx) (local.get $S)))
        (f32x4.mul (local.get $my) (local.get $C))))
      (local.set $o (f32x4.abs (f32x4.sub (local.get $y) (local.get $MID))))
      (local.set $e (f32x4.pmin
        (f32x4.pmin (f32x4.sub (local.get $x) (local.get $X1))
          (f32x4.sub (local.get $X2) (local.get $x)))
        (f32x4.pmin (f32x4.sub (local.get $o) (local.get $B1))
          (f32x4.sub (local.get $B2) (local.get $o)))))
      (local.set $e (f32x4.pmax (local.get $ZERO)
        (f32x4.pmin (local.get $ONE)
          (f32x4.mul (local.get $e) (local.get $PER)))))
      (v128.store (i32.add (local.get $pairs) (local.get $i))
        (f32x4.sub (v128.load (i32.add (local.get $pairs) (local.get $i)))
          (v128.and (f32x4.mul (local.get $e) (local.get $W))
            (v128.and (f32x4.ge (local.get $y) (local.get $Y1))
              (f32x4.lt (local.get $y) (local.get $Y2))))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; By the farther either of his first two tenths is from px py and qx qy,
  ;; squared, by w, off its score.
  (func (export "going") (param $K i32) (param $at i32) (param $l i32)
    (param $px f32) (param $py f32) (param $qx f32) (param $qy f32) (param $w f32)
    (local $aty i32) (local $bt i32) (local $bty i32) (local $i i32) (local $dx v128) (local $dy v128) (local $m v128)
    (local $PX v128) (local $PY v128) (local $QX v128) (local $QY v128)
    (local $W v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $bt (i32.add (local.get $aty) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $bty (i32.add (local.get $bt) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $PX (f32x4.splat (local.get $px)))
    (local.set $PY (f32x4.splat (local.get $py)))
    (local.set $QX (f32x4.splat (local.get $qx)))
    (local.set $QY (f32x4.splat (local.get $qy)))
    (local.set $W (f32x4.splat (local.get $w)))
    (loop $k
      (local.set $dx (f32x4.sub (v128.load (i32.add (local.get $at) (local.get $i))) (local.get $PX)))
      (local.set $dy (f32x4.sub (v128.load (i32.add (local.get $aty) (local.get $i))) (local.get $PY)))
      (local.set $m (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy))))
      (local.set $dx (f32x4.sub (v128.load (i32.add (local.get $bt) (local.get $i))) (local.get $QX)))
      (local.set $dy (f32x4.sub (v128.load (i32.add (local.get $bty) (local.get $i))) (local.get $QY)))
      (v128.store (i32.add (local.get $l) (local.get $i))
        (f32x4.sub (v128.load (i32.add (local.get $l) (local.get $i)))
          (f32x4.mul (f32x4.pmax (local.get $m) (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy))))
            (local.get $W))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; Into near: how near each comes at that tenth to a man at x y, squared, where
  ;; nearer than what is there.
  (func (export "bodies") (param $K i32) (param $at i32) (param $near i32)
    (param $x f32) (param $y f32)
    (local $aty i32) (local $i i32) (local $dx v128) (local $dy v128)
    (local $X v128) (local $Y v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $X (f32x4.splat (local.get $x)))
    (local.set $Y (f32x4.splat (local.get $y)))
    (loop $k
      (local.set $dx (f32x4.sub (v128.load (i32.add (local.get $at) (local.get $i)))
        (local.get $X)))
      (local.set $dy (f32x4.sub (v128.load (i32.add (local.get $aty) (local.get $i)))
        (local.get $Y)))
      (v128.store (i32.add (local.get $near) (local.get $i))
        (f32x4.pmin (v128.load (i32.add (local.get $near) (local.get $i)))
          (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy)))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; Into keep: nearer x y than r by how much, where more than what is there.
  (func (export "held") (param $K i32) (param $at i32) (param $keep i32)
    (param $x f32) (param $y f32) (param $r f32)
    (local $aty i32) (local $i i32) (local $dx v128) (local $dy v128)
    (local $X v128) (local $Y v128) (local $R v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $X (f32x4.splat (local.get $x)))
    (local.set $Y (f32x4.splat (local.get $y)))
    (local.set $R (f32x4.splat (local.get $r)))
    (loop $k
      (local.set $dx (f32x4.sub (v128.load (i32.add (local.get $at) (local.get $i)))
        (local.get $X)))
      (local.set $dy (f32x4.sub (v128.load (i32.add (local.get $aty) (local.get $i)))
        (local.get $Y)))
      (v128.store (i32.add (local.get $keep) (local.get $i))
        (f32x4.pmax (v128.load (i32.add (local.get $keep) (local.get $i)))
          (f32x4.sub (local.get $R) (f32x4.sqrt (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy)))))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; Into ball: how near each comes at that tenth to the way from x y on by vx vy
  ;; (v2: 1 over its square), squared, where nearer than what is there. The
  ;; nearest any comes, returned.
  (func (export "ball") (param $K i32) (param $at i32) (param $ball i32)
    (param $x f32) (param $y f32) (param $vx f32) (param $vy f32) (param $v2 f32)
    (result f32)
    (local $aty i32) (local $i i32) (local $dx v128) (local $dy v128) (local $h v128) (local $least v128)
    (local $X v128) (local $Y v128) (local $VX v128) (local $VY v128)
    (local $V2 v128) (local $ONE v128) (local $ZERO v128)
    (local.set $least (f32x4.splat (f32.const inf)))
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $X (f32x4.splat (local.get $x)))
    (local.set $Y (f32x4.splat (local.get $y)))
    (local.set $VX (f32x4.splat (local.get $vx)))
    (local.set $VY (f32x4.splat (local.get $vy)))
    (local.set $V2 (f32x4.splat (local.get $v2)))
    (local.set $ONE (v128.const f32x4 1 1 1 1))
    (local.set $ZERO (v128.const f32x4 0 0 0 0))
    (loop $k
      (local.set $dx (f32x4.sub (v128.load (i32.add (local.get $at) (local.get $i)))
        (local.get $X)))
      (local.set $dy (f32x4.sub (v128.load (i32.add (local.get $aty) (local.get $i)))
        (local.get $Y)))
      (local.set $h (f32x4.pmin (local.get $ONE) (f32x4.pmax (local.get $ZERO)
        (f32x4.mul (f32x4.add (f32x4.mul (local.get $dx) (local.get $VX))
          (f32x4.mul (local.get $dy) (local.get $VY))) (local.get $V2)))))
      (local.set $dx (f32x4.sub (local.get $dx) (f32x4.mul (local.get $h) (local.get $VX))))
      (local.set $dy (f32x4.sub (local.get $dy) (f32x4.mul (local.get $h) (local.get $VY))))
      (local.set $h (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy))))
      (local.set $least (f32x4.pmin (local.get $least) (local.get $h)))
      (v128.store (i32.add (local.get $ball) (local.get $i))
        (f32x4.pmin (v128.load (i32.add (local.get $ball) (local.get $i))) (local.get $h)))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K))))
    (f32.min
      (f32.min (f32x4.extract_lane 0 (local.get $least)) (f32x4.extract_lane 1 (local.get $least)))
      (f32.min (f32x4.extract_lane 2 (local.get $least)) (f32x4.extract_lane 3 (local.get $least)))))

  ;; Into pairs: those within `max` of x y at that tenth, by a number for every
  ;; so many feet out (`per` of them a foot; `top` the last), even between them.
  ;; At `tab` each number, and how much more the next one is, two float32.
  ;; (Which it is, times 8, is the low bits of it added to 2 to the 20th.)
  (func (export "pairs") (param $K i32) (param $at i32) (param $pairs i32)
    (param $x f32) (param $y f32) (param $max f32) (param $per f32) (param $top f32)
    (param $tab i32)
    (local $aty i32) (local $i i32) (local $dx v128) (local $dy v128) (local $e v128)
    (local $u v128) (local $f v128) (local $b v128) (local $p v128) (local $q v128)
    (local $X v128) (local $Y v128) (local $TOP v128) (local $PER v128)
    (local $MAX v128) (local $TWO20 v128)
    (local.set $aty (i32.add (local.get $at) (i32.shl (local.get $K) (i32.const 2))))
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $X (f32x4.splat (local.get $x)))
    (local.set $Y (f32x4.splat (local.get $y)))
    (local.set $TOP (f32x4.splat (local.get $top)))
    (local.set $PER (f32x4.splat (local.get $per)))
    (local.set $MAX (f32x4.splat (local.get $max)))
    (local.set $TWO20 (v128.const f32x4 1048576 1048576 1048576 1048576))
    (loop $k
      (local.set $dx (f32x4.sub (v128.load (i32.add (local.get $at) (local.get $i)))
        (local.get $X)))
      (local.set $dy (f32x4.sub (v128.load (i32.add (local.get $aty) (local.get $i)))
        (local.get $Y)))
      (local.set $e (f32x4.sqrt (f32x4.add
        (f32x4.mul (local.get $dx) (local.get $dx))
        (f32x4.mul (local.get $dy) (local.get $dy)))))
      (local.set $u (f32x4.pmin (local.get $TOP)
        (f32x4.mul (local.get $e) (local.get $PER))))
      (local.set $f (f32x4.floor (local.get $u)))
      (local.set $b (f32x4.add (local.get $f)
        (local.get $TWO20)))
      (local.set $p
        (v128.load64_lane 0 (i32.add (local.get $tab) (i32.and (i32.const 0x7fffff)
          (i32x4.extract_lane 0 (local.get $b)))) (local.get $p)))
      (local.set $p
        (v128.load64_lane 1 (i32.add (local.get $tab) (i32.and (i32.const 0x7fffff)
          (i32x4.extract_lane 1 (local.get $b)))) (local.get $p)))
      (local.set $q
        (v128.load64_lane 0 (i32.add (local.get $tab) (i32.and (i32.const 0x7fffff)
          (i32x4.extract_lane 2 (local.get $b)))) (local.get $q)))
      (local.set $q
        (v128.load64_lane 1 (i32.add (local.get $tab) (i32.and (i32.const 0x7fffff)
          (i32x4.extract_lane 3 (local.get $b)))) (local.get $q)))
      (v128.store (i32.add (local.get $pairs) (local.get $i))
        (f32x4.add (v128.load (i32.add (local.get $pairs) (local.get $i)))
          (v128.and (f32x4.lt (local.get $e) (local.get $MAX))
            (f32x4.add
              (i8x16.shuffle 0 1 2 3 8 9 10 11 16 17 18 19 24 25 26 27
                (local.get $p) (local.get $q))
              (f32x4.mul (f32x4.sub (local.get $u) (local.get $f))
                (i8x16.shuffle 4 5 6 7 12 13 14 15 20 21 22 23 28 29 30 31
                  (local.get $p) (local.get $q)))))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 16))) (local.get $K)))))

  ;; One of them, as likely as exp(its score) - none more than 40 below the
  ;; best: r (0 to 1) of the way through them all, sixteen at a time and then
  ;; one. p and g: room for a row of K, and one for each sixteen (float32).
  (func (export "pick") (param $K i32) (param $l i32) (param $p i32)
    (param $g i32) (param $r f64) (result i32)
    (local $i i32) (local $x v128) (local $t v128) (local $n v128) (local $f v128)
    (local $M v128) (local $v v128) (local $a v128) (local $b v128)
    (local $sum f64) (local $u f64) (local $e i32) (local $one f32)
    (local $ZERO v128) (local $LOW v128) (local $LOG2E v128) (local $WHOLE v128)
    (local $C5 v128) (local $C4 v128) (local $C3 v128) (local $C2 v128)
    (local $C1 v128) (local $ONE v128) (local $LEAST v128)
    (local.set $K (i32.shl (local.get $K) (i32.const 2)))
    (local.set $M (f32x4.splat (f32.const -inf)))
    (local.set $v (local.get $M))
    (local.set $a (local.get $M))
    (local.set $b (local.get $M))
    (loop $k
      (local.set $e (i32.add (local.get $l) (local.get $i)))
      (local.set $M (f32x4.pmax (local.get $M) (v128.load (local.get $e))))
      (local.set $v (f32x4.pmax (local.get $v) (v128.load offset=16 (local.get $e))))
      (local.set $a (f32x4.pmax (local.get $a) (v128.load offset=32 (local.get $e))))
      (local.set $b (f32x4.pmax (local.get $b) (v128.load offset=48 (local.get $e))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 64))) (local.get $K))))
    (local.set $M (f32x4.pmax (f32x4.pmax (local.get $M) (local.get $v))
      (f32x4.pmax (local.get $a) (local.get $b))))
    (local.set $M (f32x4.pmax (local.get $M)
      (i8x16.shuffle 8 9 10 11 12 13 14 15 0 1 2 3 4 5 6 7
        (local.get $M) (local.get $M))))
    (local.set $M (f32x4.pmax (local.get $M)
      (i8x16.shuffle 4 5 6 7 0 1 2 3 12 13 14 15 8 9 10 11
        (local.get $M) (local.get $M))))
    (local.set $ZERO (v128.const f32x4 0 0 0 0))
    (local.set $LOW (v128.const f32x4 -41 -41 -41 -41))
    (local.set $LOG2E (v128.const f32x4 1.4426950408889634 1.4426950408889634 1.4426950408889634 1.4426950408889634))
    (local.set $WHOLE (v128.const f32x4 12582912 12582912 12582912 12582912))
    (local.set $C5 (v128.const f32x4 0.0013333558146428443 0.0013333558146428443 0.0013333558146428443 0.0013333558146428443))
    (local.set $C4 (v128.const f32x4 0.009618129107628477 0.009618129107628477 0.009618129107628477 0.009618129107628477))
    (local.set $C3 (v128.const f32x4 0.05550410866482158 0.05550410866482158 0.05550410866482158 0.05550410866482158))
    (local.set $C2 (v128.const f32x4 0.24022650695910072 0.24022650695910072 0.24022650695910072 0.24022650695910072))
    (local.set $C1 (v128.const f32x4 0.6931471805599453 0.6931471805599453 0.6931471805599453 0.6931471805599453))
    (local.set $ONE (v128.const f32x4 1.0 1.0 1.0 1.0))
    (local.set $LEAST (v128.const f32x4 -40 -40 -40 -40))
    ;; (exp: 2 to the whole part of it, in the bits of a float, by 2 to the
    ;; rest, -1/2 to 1/2, near enough.)
    (local.set $i (i32.const 0))
    (loop $k
      (local.set $v (local.get $ZERO))
      (local.set $x (f32x4.sub (v128.load offset=0 (i32.add (local.get $l) (local.get $i)))
        (local.get $M)))
      (local.set $t (f32x4.mul (f32x4.pmax (local.get $x) (local.get $LOW))
        (local.get $LOG2E)))
      (local.set $n (f32x4.add (local.get $t)
        (local.get $WHOLE)))
      (local.set $f (f32x4.sub (local.get $t) (f32x4.sub (local.get $n)
        (local.get $WHOLE))))
      (local.set $f
        (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (local.get $C5)
        (local.get $f)) (local.get $C4))
        (local.get $f)) (local.get $C3))
        (local.get $f)) (local.get $C2))
        (local.get $f)) (local.get $C1))
        (local.get $f)) (local.get $ONE)))
      (local.set $f (v128.and
        (f32x4.mul (local.get $f) (i32x4.add (i32x4.shl (local.get $n) (i32.const 23))
          (local.get $ONE)))
        (f32x4.gt (local.get $x) (local.get $LEAST))))
      (v128.store offset=0 (i32.add (local.get $p) (local.get $i)) (local.get $f))
      (local.set $v (f32x4.add (local.get $v) (local.get $f)))
      (local.set $x (f32x4.sub (v128.load offset=16 (i32.add (local.get $l) (local.get $i)))
        (local.get $M)))
      (local.set $t (f32x4.mul (f32x4.pmax (local.get $x) (local.get $LOW))
        (local.get $LOG2E)))
      (local.set $n (f32x4.add (local.get $t)
        (local.get $WHOLE)))
      (local.set $f (f32x4.sub (local.get $t) (f32x4.sub (local.get $n)
        (local.get $WHOLE))))
      (local.set $f
        (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (local.get $C5)
        (local.get $f)) (local.get $C4))
        (local.get $f)) (local.get $C3))
        (local.get $f)) (local.get $C2))
        (local.get $f)) (local.get $C1))
        (local.get $f)) (local.get $ONE)))
      (local.set $f (v128.and
        (f32x4.mul (local.get $f) (i32x4.add (i32x4.shl (local.get $n) (i32.const 23))
          (local.get $ONE)))
        (f32x4.gt (local.get $x) (local.get $LEAST))))
      (v128.store offset=16 (i32.add (local.get $p) (local.get $i)) (local.get $f))
      (local.set $v (f32x4.add (local.get $v) (local.get $f)))
      (local.set $x (f32x4.sub (v128.load offset=32 (i32.add (local.get $l) (local.get $i)))
        (local.get $M)))
      (local.set $t (f32x4.mul (f32x4.pmax (local.get $x) (local.get $LOW))
        (local.get $LOG2E)))
      (local.set $n (f32x4.add (local.get $t)
        (local.get $WHOLE)))
      (local.set $f (f32x4.sub (local.get $t) (f32x4.sub (local.get $n)
        (local.get $WHOLE))))
      (local.set $f
        (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (local.get $C5)
        (local.get $f)) (local.get $C4))
        (local.get $f)) (local.get $C3))
        (local.get $f)) (local.get $C2))
        (local.get $f)) (local.get $C1))
        (local.get $f)) (local.get $ONE)))
      (local.set $f (v128.and
        (f32x4.mul (local.get $f) (i32x4.add (i32x4.shl (local.get $n) (i32.const 23))
          (local.get $ONE)))
        (f32x4.gt (local.get $x) (local.get $LEAST))))
      (v128.store offset=32 (i32.add (local.get $p) (local.get $i)) (local.get $f))
      (local.set $v (f32x4.add (local.get $v) (local.get $f)))
      (local.set $x (f32x4.sub (v128.load offset=48 (i32.add (local.get $l) (local.get $i)))
        (local.get $M)))
      (local.set $t (f32x4.mul (f32x4.pmax (local.get $x) (local.get $LOW))
        (local.get $LOG2E)))
      (local.set $n (f32x4.add (local.get $t)
        (local.get $WHOLE)))
      (local.set $f (f32x4.sub (local.get $t) (f32x4.sub (local.get $n)
        (local.get $WHOLE))))
      (local.set $f
        (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (f32x4.add (f32x4.mul (local.get $C5)
        (local.get $f)) (local.get $C4))
        (local.get $f)) (local.get $C3))
        (local.get $f)) (local.get $C2))
        (local.get $f)) (local.get $C1))
        (local.get $f)) (local.get $ONE)))
      (local.set $f (v128.and
        (f32x4.mul (local.get $f) (i32x4.add (i32x4.shl (local.get $n) (i32.const 23))
          (local.get $ONE)))
        (f32x4.gt (local.get $x) (local.get $LEAST))))
      (v128.store offset=48 (i32.add (local.get $p) (local.get $i)) (local.get $f))
      (local.set $v (f32x4.add (local.get $v) (local.get $f)))
      (local.set $one (f32.add
        (f32.add (f32x4.extract_lane 0 (local.get $v)) (f32x4.extract_lane 1 (local.get $v)))
        (f32.add (f32x4.extract_lane 2 (local.get $v)) (f32x4.extract_lane 3 (local.get $v)))))
      (f32.store (i32.add (local.get $g) (i32.shr_u (local.get $i) (i32.const 4)))
        (local.get $one))
      (local.set $sum (f64.add (local.get $sum) (f64.promote_f32 (local.get $one))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 64))) (local.get $K))))
    (local.set $u (f64.mul (local.get $r) (local.get $sum)))
    ;; (The sixteen he is in: the last with any, should the sums' rounding run
    ;; him past them all.)
    (local.set $i (i32.const 0))
    (local.set $e (i32.const 0))
    (block $in
      (loop $k
        (local.set $one (f32.load (i32.add (local.get $g)
          (i32.shr_u (local.get $i) (i32.const 4)))))
        (if (f32.gt (local.get $one) (f32.const 0))
          (then
            (local.set $e (local.get $i))
            (br_if $in (f64.le (local.get $u) (f64.promote_f32 (local.get $one))))
            (local.set $u (f64.sub (local.get $u) (f64.promote_f32 (local.get $one))))))
        (br_if $k (i32.lt_u
          (local.tee $i (i32.add (local.get $i) (i32.const 64))) (local.get $K)))))
    (local.set $i (local.get $e))
    (local.set $K (i32.add (local.get $i) (i32.const 64)))
    (loop $k
      (local.set $one (f32.load (i32.add (local.get $p) (local.get $i))))
      (if (f32.gt (local.get $one) (f32.const 0))
        (then
          (local.set $e (local.get $i))
          (local.set $u (f64.sub (local.get $u) (f64.promote_f32 (local.get $one))))
          (if (f64.le (local.get $u) (f64.const 0))
            (then (return (i32.shr_u (local.get $e) (i32.const 2)))))))
      (br_if $k (i32.lt_u
        (local.tee $i (i32.add (local.get $i) (i32.const 4))) (local.get $K))))
    (i32.shr_u (local.get $e) (i32.const 2))))
