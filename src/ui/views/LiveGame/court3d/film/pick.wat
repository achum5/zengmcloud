;; THE FILM LOOKED THROUGH, for a man's whole stretch in one go (see pick.ts,
;; which has every one of these written plainly too: for a browser without these,
;; and to check them by - the very same choices). All that is weighed up is whole
;; numbers, squares of them summed eight at a time.
;;
;; Where each thing is: pick.ts's AT, the same numbers here; the film's own and
;; his path's in the table at 0, read into the $w_ ones as it starts.
;; Assembled by wabt's wat2wasm (SIMD on), into pick.wasm.ts.
(module
  (memory (export "mem") 1)
  (global $w_film (mut i32) (i32.const 0))
  (global $w_next (mut i32) (i32.const 0))
  (global $w_order (mut i32) (i32.const 0))
  (global $w_place (mut i32) (i32.const 0))
  (global $w_of (mut i32) (i32.const 0))
  (global $w_left (mut i32) (i32.const 0))
  (global $w_start (mut i32) (i32.const 0))
  (global $w_group (mut i32) (i32.const 0))
  (global $w_centers (mut i32) (i32.const 0))
  (global $w_own (mut i32) (i32.const 0))
  (global $w_x (mut i32) (i32.const 0))
  (global $w_y (mut i32) (i32.const 0))
  (global $w_yaw (mut i32) (i32.const 0))
  (global $w_goal (mut i32) (i32.const 0))
  (global $w_told (mut i32) (i32.const 0))
  (global $w_line (mut i32) (i32.const 0))
  (global $w_hoopF (mut i32) (i32.const 0))
  (global $w_hoopS (mut i32) (i32.const 0))
  (global $w_low (mut i32) (i32.const 0))
  (global $w_lowBy (mut i32) (i32.const 0))
  (global $w_beat (mut i32) (i32.const 0))
  (global $w_ball (mut i32) (i32.const 0))
  (global $w_turns (mut i32) (i32.const 0))
  (global $w_lean (mut i32) (i32.const 0))
  (global $w_seg (mut i32) (i32.const 0))
  ;; What it goes by (pick.ts GOES_BY), and the whole ones (COUNTS).
  (global $unit (mut f64) (f64.const 0))
  (global $never (mut i32) (i32.const 0))
  (global $N (mut i32) (i32.const 0))
  (global $groups (mut i32) (i32.const 0))
  (global $beam (mut i32) (i32.const 0))
  (global $from (mut i32) (i32.const 0))
  (global $most (mut i32) (i32.const 0))
  (global $near (mut i32) (i32.const 0))
  (global $each (mut i32) (i32.const 0))
  (global $leanBy (mut i32) (i32.const 0))
  (global $dear (mut i32) (i32.const 0))
  (global $again (mut i32) (i32.const 0))
  (global $beside (mut i32) (i32.const 0))
  ;; Him as he is now: how low and how much that counts, the row his room to
  ;; lean is in; the way to the hoop, and a pass's, from how he is told to face -
  ;; steps of 240 round - and how much each counts.
  (global $low (mut i32) (i32.const 0))
  (global $lowBy (mut i32) (i32.const 0))
  (global $room (mut i32) (i32.const 0))
  (global $goal (mut i32) (i32.const 0))
  (global $line (mut i32) (i32.const 0))
  (global $told (mut i32) (i32.const 0))
  (global $lineBy (mut i32) (i32.const 0))
  (global $segs (mut i32) (i32.const 0))

  (func $nearest (param $x f64) (result f64)
    (f64.floor (f64.add (local.get $x) (f64.const 0.5))))
  ;; (An angle in steps, once round.)
  (func $round (param $a i32) (result i32)
    (i32.rem_s (i32.add (i32.rem_s (local.get $a) (i32.const 240)) (i32.const 240))
      (i32.const 240)))
  ;; (How far off nothing that is, either way, squared.)
  (func $off2 (param $a i32) (result i32)
    (if (i32.gt_s (local.get $a) (i32.const 120))
      (then (local.set $a (i32.sub (i32.const 240) (local.get $a)))))
    (i32.mul (local.get $a) (local.get $a)))
  (func $sum (param $v v128) (result i32)
    (local.set $v (i32x4.add (local.get $v)
      (i8x16.shuffle 8 9 10 11 12 13 14 15 0 1 2 3 4 5 6 7 (local.get $v) (local.get $v))))
    (i32.add (i32x4.extract_lane 0 (local.get $v)) (i32x4.extract_lane 1 (local.get $v))))

  ;; His path at the frame $at, told off the way the row $off has it there: ten
  ;; numbers at $to, sixteen of them with the last ones nothing - and in a mirror,
  ;; at $to + 32.
  (func $says (param $at i32) (param $off i32) (param $turn i32) (param $to i32) (param $hoop i32)
    (local $x f64) (local $y f64) (local $th f64) (local $c f64) (local $s f64)
    (local $dx f64) (local $dy f64) (local $k f64)
    (local $a0 v128) (local $a1 v128) (local $a2 v128) (local $v v128)
    (local $col i32) (local $l i32) (local $then i32)
    (local.set $at (i32.shl (local.get $at) (i32.const 2)))
    (local.set $x (f64.promote_f32 (f32.load (i32.add (global.get $w_x) (local.get $at)))))
    (local.set $y (f64.promote_f32 (f32.load (i32.add (global.get $w_y) (local.get $at)))))
    (local.set $th (f64.promote_f32 (f32.load (i32.add (local.get $off) (local.get $at)))))
    (local.set $c (f64.promote_f32 (f32.load (local.get $turn))))
    (local.set $s (f64.promote_f32 (f32.load offset=4 (local.get $turn))))
    (local.set $col (i32.const 8928))
    (local.set $l (i32.const 15872))
    (loop $look
      (local.set $then (i32.add (local.get $at)
        (i32.shl (i32.trunc_f64_s (f64.load (local.get $l))) (i32.const 2))))
      (local.set $dx (f64.sub
        (f64.promote_f32 (f32.load (i32.add (global.get $w_x) (local.get $then)))) (local.get $x)))
      (local.set $dy (f64.sub
        (f64.promote_f32 (f32.load (i32.add (global.get $w_y) (local.get $then)))) (local.get $y)))
      (local.set $k (f64.load offset=8 (local.get $l)))
      ;; (Forward.)
      (local.set $v (f32x4.splat (f32.demote_f64 (f64.mul (f64.add
        (f64.mul (local.get $dx) (local.get $c)) (f64.mul (local.get $dy) (local.get $s)))
        (local.get $k)))))
      (local.set $a0 (f32x4.add (local.get $a0) (f32x4.mul (v128.load (local.get $col)) (local.get $v))))
      (local.set $a1 (f32x4.add (local.get $a1) (f32x4.mul (v128.load offset=16 (local.get $col)) (local.get $v))))
      (local.set $a2 (f32x4.add (local.get $a2) (f32x4.mul (v128.load offset=32 (local.get $col)) (local.get $v))))
      ;; (To his left.)
      (local.set $v (f32x4.splat (f32.demote_f64 (f64.mul (f64.sub
        (f64.mul (local.get $dy) (local.get $c)) (f64.mul (local.get $dx) (local.get $s)))
        (local.get $k)))))
      (local.set $a0 (f32x4.add (local.get $a0) (f32x4.mul (v128.load offset=48 (local.get $col)) (local.get $v))))
      (local.set $a1 (f32x4.add (local.get $a1) (f32x4.mul (v128.load offset=64 (local.get $col)) (local.get $v))))
      (local.set $a2 (f32x4.add (local.get $a2) (f32x4.mul (v128.load offset=80 (local.get $col)) (local.get $v))))
      ;; (How far round.)
      (local.set $v (f32x4.splat (f32.demote_f64 (f64.mul (f64.sub
        (f64.promote_f32 (f32.load (i32.add (local.get $off) (local.get $then)))) (local.get $th))
        (f64.load offset=16 (local.get $l))))))
      (local.set $a0 (f32x4.add (local.get $a0) (f32x4.mul (v128.load offset=96 (local.get $col)) (local.get $v))))
      (local.set $a1 (f32x4.add (local.get $a1) (f32x4.mul (v128.load offset=112 (local.get $col)) (local.get $v))))
      (local.set $a2 (f32x4.add (local.get $a2) (f32x4.mul (v128.load offset=128 (local.get $col)) (local.get $v))))
      (local.set $col (i32.add (local.get $col) (i32.const 144)))
      (br_if $look (i32.lt_u
        (local.tee $l (i32.add (local.get $l) (i32.const 24))) (i32.const 16064))))
    (if (local.get $hoop) (then
      (local.set $v (v128.load32_splat (i32.add (global.get $w_hoopF) (local.get $at))))
      (local.set $a0 (f32x4.add (local.get $a0) (f32x4.mul (v128.load (local.get $col)) (local.get $v))))
      (local.set $a1 (f32x4.add (local.get $a1) (f32x4.mul (v128.load offset=16 (local.get $col)) (local.get $v))))
      (local.set $a2 (f32x4.add (local.get $a2) (f32x4.mul (v128.load offset=32 (local.get $col)) (local.get $v))))
      (local.set $v (v128.load32_splat (i32.add (global.get $w_hoopS) (local.get $at))))
      (local.set $a0 (f32x4.add (local.get $a0) (f32x4.mul (v128.load offset=48 (local.get $col)) (local.get $v))))
      (local.set $a1 (f32x4.add (local.get $a1) (f32x4.mul (v128.load offset=64 (local.get $col)) (local.get $v))))
      (local.set $a2 (f32x4.add (local.get $a2) (f32x4.mul (v128.load offset=80 (local.get $col)) (local.get $v))))))
    ;; (To whole numbers, none past 8191.)
    (local.set $v (f32x4.splat (f32.demote_f64 (f64.load (i32.const 184)))))
    (local.set $a0 (i16x8.min_s (i16x8.splat (i32.const 8191)) (i16x8.max_s (i16x8.splat (i32.const -8191))
      (i16x8.narrow_i32x4_s
        (i32x4.trunc_sat_f32x4_s (f32x4.floor (f32x4.add (f32x4.mul (local.get $a0) (local.get $v)) (f32x4.splat (f32.const 0.5)))))
        (i32x4.trunc_sat_f32x4_s (f32x4.floor (f32x4.add (f32x4.mul (local.get $a1) (local.get $v)) (f32x4.splat (f32.const 0.5)))))))))
    (local.set $a2 (i16x8.min_s (i16x8.splat (i32.const 8191)) (i16x8.max_s (i16x8.splat (i32.const -8191))
      (i16x8.narrow_i32x4_s
        (i32x4.trunc_sat_f32x4_s (f32x4.floor (f32x4.add (f32x4.mul (local.get $a2) (local.get $v)) (f32x4.splat (f32.const 0.5)))))
        (v128.const i32x4 0 0 0 0)))))
    (v128.store (local.get $to) (local.get $a0))
    (v128.store offset=16 (local.get $to) (local.get $a2))
    (v128.store offset=32 (local.get $to) (i16x8.mul (local.get $a0) (v128.load (i32.const 8320))))
    (v128.store offset=48 (local.get $to) (i16x8.mul (local.get $a2) (v128.load (i32.const 8336)))))

  ;; What having the ball as he does counts for each way of having it.
  (func $table (param $has i32) (param $beat f64)
    (local $k i32) (local $u i32) (local $other i32) (local $way i32) (local $mir i32)
    (local $nearest i32) (local $off f64) (local $by f64) (local $more f64) (local $cost i32)
    (local.set $has (i32.shl (local.get $has) (i32.const 5)))
    (loop $each
      (local.set $other (i32.load offset=896 (i32.shl (i32.add (local.get $has) (local.get $k)) (i32.const 2))))
      (local.set $way (i32.load8_u offset=4992 (i32.add (local.get $has) (local.get $k))))
      (local.set $mir (i32.load8_u offset=8384 (local.get $k)))
      (local.set $by (f64.load offset=320 (i32.shl (local.get $way) (i32.const 3))))
      (local.set $nearest (i32.const 0x7fffffff))
      (local.set $u (i32.const 0))
      (loop $beats
        (local.set $off (f64.abs (f64.sub
          (f64.div (f64.add (f64.convert_i32_s (local.get $u)) (f64.const 0.5)) (f64.const 16))
          (local.get $beat))))
        (local.set $more (if (result f64) (i32.eqz (local.get $way))
          (then (f64.const 0))
          (else (if (result f64) (i32.eq (local.get $way) (i32.const 1))
            (then (f64.mul (local.get $by)
              (f64.min (local.get $off) (f64.sub (f64.const 1) (local.get $off)))))
            (else (f64.mul (f64.mul (local.get $by) (local.get $off)) (local.get $off)))))))
        (local.set $cost (i32.add (local.get $other)
          (i32.trunc_sat_f64_s (call $nearest (f64.div (local.get $more) (global.get $unit))))))
        (i32.store offset=6016
          (i32.shl (i32.load8_u offset=8416
            (i32.add (i32.shl (local.get $k) (i32.const 4)) (local.get $u))) (i32.const 2))
          (local.get $cost))
        (i32.store offset=7040
          (i32.shl (i32.load8_u offset=8416
            (i32.add (i32.shl (local.get $mir) (i32.const 4)) (local.get $u))) (i32.const 2))
          (local.get $cost))
        (if (i32.lt_s (local.get $cost) (local.get $nearest))
          (then (local.set $nearest (local.get $cost))))
        (br_if $beats (i32.lt_u
          (local.tee $u (i32.add (local.get $u) (i32.const 1))) (i32.const 16))))
      (i32.store offset=8064 (i32.shl (local.get $k) (i32.const 2)) (local.get $nearest))
      (i32.store offset=8192 (i32.shl (local.get $mir) (i32.const 2)) (local.get $nearest))
      (br_if $each (i32.lt_u
        (local.tee $k (i32.add (local.get $k) (i32.const 1))) (i32.const 32)))))

  ;; How far the $j'th film frame (as they are looked through) goes from the way
  ;; he goes; $mir 1 its mirror image.
  (func $fits (param $j i32) (param $mir i32) (result i32)
    (local $at i32) (local $ball i32) (local $d i32) (local $way i32) (local $row i32)
    (local $face i32) (local $e i32) (local $v v128) (local $lo v128) (local $hi v128)
    (local.set $at (i32.add (global.get $w_film) (i32.shl (local.get $j) (i32.const 4))))
    (local.set $ball (i32.load8_u offset=10 (local.get $at)))
    (local.set $d (i32.add
      (i32.load offset=6016
        (i32.shl (i32.add (i32.shl (local.get $mir) (i32.const 8)) (local.get $ball)) (i32.const 2)))
      (i32.add
        (i32.shr_s (i32.mul (i32.load8_u offset=13 (local.get $at)) (global.get $dear)) (i32.const 8))
        (i32.load (i32.add (global.get $w_own) (i32.shl
          (i32.load16_u (i32.add (global.get $w_of) (i32.shl (local.get $j) (i32.const 1))))
          (i32.const 2)))))))
    (if (i32.ge_s (local.get $d) (global.get $never)) (then (return (local.get $d))))
    (local.set $row (local.get $mir))
    (if (i32.ge_u (local.get $ball) (i32.const 16)) (then
      (local.set $face (i32.load8_s offset=12 (local.get $at)))
      (if (local.get $mir) (then (local.set $face (i32.sub (i32.const 0) (local.get $face)))))
      (if (i32.ge_u (local.get $ball) (i32.const 128))
        (then
          (if (i32.gt_s (global.get $lineBy) (i32.const 0)) (then
            (local.set $d (i32.add (local.get $d) (i32.shr_s (i32.mul
              (call $off2 (call $round (i32.add (global.get $line) (local.get $face))))
              (global.get $lineBy)) (i32.const 8)))))))
        (else
          (local.set $face (call $round (i32.add (global.get $goal) (local.get $face))))
          (local.set $d (i32.add (local.get $d) (i32.shr_s (i32.mul
            (call $off2 (local.get $face)) (global.get $told)) (i32.const 8))))
          (local.set $way (i32.rem_u
            (i32.sub (i32.const 24) (i32.div_u (i32.add (local.get $face) (i32.const 5)) (i32.const 10)))
            (i32.const 24)))
          (local.set $row (i32.add (local.get $row) (i32.const 2)))))))
    (if (i32.gt_s (global.get $lowBy) (i32.const 0)) (then
      (local.set $e (i32.sub (global.get $low) (i32.load16_s offset=14 (local.get $at))))
      (if (i32.lt_s (local.get $e) (i32.const 0))
        (then (local.set $e (i32.sub (i32.const 0) (local.get $e)))))
      (if (i32.gt_s (local.get $e) (i32.const 1023)) (then (local.set $e (i32.const 1023))))
      (local.set $d (i32.add (local.get $d) (i32.shr_s (i32.mul
        (i32.mul (local.get $e) (local.get $e)) (global.get $lowBy)) (i32.const 12))))))
    (local.set $e (i32.sub (i32.load8_s offset=11 (local.get $at))
      (i32.load8_u (i32.add (global.get $room) (local.get $way)))))
    (if (i32.gt_s (local.get $e) (i32.const 0)) (then
      (local.set $d (i32.add (local.get $d) (i32.shr_s (i32.mul
        (i32.mul (local.get $e) (local.get $e)) (global.get $leanBy)) (i32.const 4))))))
    (local.set $row (i32.shl (local.get $row) (i32.const 5)))
    (local.set $v (v128.and (v128.load (local.get $at))
      (v128.const i8x16 -1 -1 -1 -1 -1 -1 -1 -1 -1 -1 0 0 0 0 0 0)))
    (local.set $lo (i16x8.sub (v128.load offset=10176 (local.get $row))
      (i16x8.shl (i16x8.extend_low_i8x16_s (local.get $v)) (i32.const 2))))
    (local.set $hi (i16x8.sub (v128.load offset=10192 (local.get $row))
      (i16x8.shl (i16x8.extend_high_i8x16_s (local.get $v)) (i32.const 2))))
    (i32.add (local.get $d) (call $sum (i32x4.add
      (i32x4.dot_i16x8_s (local.get $lo) (local.get $lo))
      (i32x4.dot_i16x8_s (local.get $hi) (local.get $hi))))))

  ;; THE FILM THAT GOES HIS WAY BEST: the $most nearest of the groups he is among,
  ;; none as far as $under - the furthest of them on top (a heap), out as a nearer
  ;; one comes. How many.
  (func $look (param $under i32) (result i32)
    (local $x i32) (local $g i32) (local $d i32) (local $kind i32) (local $last i32)
    (local $r i32) (local $row i32) (local $lo v128) (local $hi v128)
    (local $m i32) (local $mir i32) (local $j i32) (local $to i32) (local $i i32) (local $c i32)
    (local.set $last (i32.shl (i32.sub (global.get $near) (i32.const 1)) (i32.const 2)))
    (loop $far
      (i32.store offset=15232 (local.get $r) (i32.const 0x7fffffff))
      (br_if $far (i32.le_u
        (local.tee $r (i32.add (local.get $r) (i32.const 4))) (local.get $last))))
    (loop $both
      (local.set $g (i32.const 0))
      (loop $group
        (local.set $kind (i32.load8_u (i32.add (global.get $w_group) (local.get $g))))
        (local.set $d (i32.load offset=8064
          (i32.shl (i32.add (i32.shl (local.get $x) (i32.const 5))
            (i32.and (local.get $kind) (i32.const 31))) (i32.const 2))))
        (block $no
          (br_if $no (i32.ge_s (local.get $d) (global.get $never)))
          (local.set $row (i32.shl (i32.add (local.get $x)
            (i32.shr_u (local.get $kind) (i32.const 6))) (i32.const 5)))
          (local.set $r (i32.add (global.get $w_centers) (i32.shl (local.get $g) (i32.const 5))))
          (local.set $lo (i16x8.sub (v128.load offset=10176 (local.get $row)) (v128.load (local.get $r))))
          (local.set $hi (i16x8.sub (v128.load offset=10192 (local.get $row)) (v128.load offset=16 (local.get $r))))
          (local.set $d (i32.add (local.get $d) (call $sum (i32x4.add
            (i32x4.dot_i16x8_s (local.get $lo) (local.get $lo))
            (i32x4.dot_i16x8_s (local.get $hi) (local.get $hi))))))
          (br_if $no (i32.ge_s (local.get $d) (i32.load offset=15232 (local.get $last))))
          (local.set $r (local.get $last))
          (block $there
            (loop $up
              (br_if $there (i32.eqz (local.get $r)))
              (br_if $there (i32.le_s (i32.load offset=15228 (local.get $r)) (local.get $d)))
              (i32.store offset=15232 (local.get $r) (i32.load offset=15228 (local.get $r)))
              (i32.store offset=15168 (local.get $r) (i32.load offset=15164 (local.get $r)))
              (local.set $r (i32.sub (local.get $r) (i32.const 4)))
              (br $up)))
          (i32.store offset=15232 (local.get $r) (local.get $d))
          (i32.store offset=15168 (local.get $r)
            (i32.add (i32.mul (local.get $x) (global.get $groups)) (local.get $g))))
        (br_if $group (i32.lt_u
          (local.tee $g (i32.add (local.get $g) (i32.const 1))) (global.get $groups))))
      (br_if $both (i32.lt_u
        (local.tee $x (i32.add (local.get $x) (i32.const 1))) (i32.const 2))))
    (local.set $r (i32.const 0))
    (block $done
      (loop $nearest
        (br_if $done (i32.gt_u (local.get $r) (local.get $last)))
        (br_if $done (i32.eq (i32.load offset=15232 (local.get $r)) (i32.const 0x7fffffff)))
        (local.set $g (i32.load offset=15168 (local.get $r)))
        (local.set $mir (i32.ge_u (local.get $g) (global.get $groups)))
        (local.set $g (i32.add (global.get $w_start) (i32.shl
          (i32.sub (local.get $g) (i32.mul (local.get $mir) (global.get $groups))) (i32.const 2))))
        (local.set $j (i32.load (local.get $g)))
        (local.set $to (i32.load offset=4 (local.get $g)))
        (block $gone
          (loop $frame
            (br_if $gone (i32.ge_u (local.get $j) (local.get $to)))
            (local.set $d (call $fits (local.get $j) (local.get $mir)))
            (block $no
              (if (i32.lt_u (local.get $m) (global.get $most))
                (then
                  (br_if $no (i32.ge_s (local.get $d) (local.get $under)))
                  (local.set $i (local.get $m))
                  (local.set $m (i32.add (local.get $m) (i32.const 1)))
                  (block $there
                    (loop $rise
                      (br_if $there (i32.eqz (local.get $i)))
                      (local.set $c (i32.shr_u (i32.sub (local.get $i) (i32.const 1)) (i32.const 1)))
                      (br_if $there (i32.ge_s
                        (i32.load offset=14784 (i32.shl (local.get $c) (i32.const 2))) (local.get $d)))
                      (i32.store offset=14784 (i32.shl (local.get $i) (i32.const 2))
                        (i32.load offset=14784 (i32.shl (local.get $c) (i32.const 2))))
                      (i32.store offset=14400 (i32.shl (local.get $i) (i32.const 2))
                        (i32.load offset=14400 (i32.shl (local.get $c) (i32.const 2))))
                      (local.set $i (local.get $c))
                      (br $rise))))
                (else
                  (br_if $no (i32.ge_s (local.get $d) (i32.load (i32.const 14784))))
                  (local.set $i (i32.const 0))
                  (block $there
                    (loop $sink
                      (local.set $c (i32.add (i32.shl (local.get $i) (i32.const 1)) (i32.const 1)))
                      (br_if $there (i32.ge_u (local.get $c) (local.get $m)))
                      (if (i32.lt_u (i32.add (local.get $c) (i32.const 1)) (local.get $m)) (then
                        (if (i32.gt_s
                          (i32.load offset=14788 (i32.shl (local.get $c) (i32.const 2)))
                          (i32.load offset=14784 (i32.shl (local.get $c) (i32.const 2))))
                          (then (local.set $c (i32.add (local.get $c) (i32.const 1)))))))
                      (br_if $there (i32.le_s
                        (i32.load offset=14784 (i32.shl (local.get $c) (i32.const 2))) (local.get $d)))
                      (i32.store offset=14784 (i32.shl (local.get $i) (i32.const 2))
                        (i32.load offset=14784 (i32.shl (local.get $c) (i32.const 2))))
                      (i32.store offset=14400 (i32.shl (local.get $i) (i32.const 2))
                        (i32.load offset=14400 (i32.shl (local.get $c) (i32.const 2))))
                      (local.set $i (local.get $c))
                      (br $sink)))))
              (i32.store offset=14784 (i32.shl (local.get $i) (i32.const 2)) (local.get $d))
              (i32.store offset=14400 (i32.shl (local.get $i) (i32.const 2))
                (i32.add
                  (i32.load16_u (i32.add (global.get $w_order) (i32.shl (local.get $j) (i32.const 1))))
                  (i32.mul (local.get $mir) (global.get $N)))))
            (local.set $j (i32.add (local.get $j) (i32.const 1)))
            (br $frame)))
        (local.set $r (i32.add (local.get $r) (i32.const 4)))
        (br $nearest)))
    (local.get $m))

  ;; (How far round from the way he is told to face that film has him.)
  (func $facing (param $own i32) (param $mir i32) (result i32)
    (local $at i32) (local $ball i32) (local $face i32)
    (local.set $at (i32.add (global.get $w_film) (i32.shl
      (i32.load16_u (i32.add (global.get $w_place) (i32.shl (local.get $own) (i32.const 1))))
      (i32.const 4))))
    (local.set $ball (i32.load8_u offset=10 (local.get $at)))
    (if (i32.or (i32.lt_u (local.get $ball) (i32.const 16)) (i32.ge_u (local.get $ball) (i32.const 128)))
      (then (return (i32.const 0))))
    (local.set $face (i32.load8_s offset=12 (local.get $at)))
    (if (local.get $mir) (then (local.set $face (i32.sub (i32.const 0) (local.get $face)))))
    (call $round (i32.add (global.get $goal) (local.get $face))))

  ;; (The best $beam of $count first, in order, in the row from $row on.)
  (func $least (param $count i32) (param $row i32) (result i32)
    (local $k i32) (local $a i32) (local $b i32) (local $x i32) (local $end i32)
    (local $c f64) (local $t f64) (local $q i32) (local $i i32) (local $j i32)
    (local.set $k (select (local.get $count) (global.get $beam)
      (i32.lt_s (local.get $count) (global.get $beam))))
    (local.set $end (i32.add (local.get $row) (local.get $count)))
    (local.set $a (local.get $row))
    (block $done
      (loop $first
        (br_if $done (i32.ge_s (local.get $a) (i32.add (local.get $row) (local.get $k))))
        (local.set $b (local.get $a))
        (local.set $c (f64.load offset=12352 (i32.shl (local.get $a) (i32.const 3))))
        (local.set $x (i32.add (local.get $a) (i32.const 1)))
        (block $all
          (loop $next
            (br_if $all (i32.ge_s (local.get $x) (local.get $end)))
            (local.set $t (f64.load offset=12352 (i32.shl (local.get $x) (i32.const 3))))
            (if (f64.lt (local.get $t) (local.get $c)) (then
              (local.set $c (local.get $t))
              (local.set $b (local.get $x))))
            (local.set $x (i32.add (local.get $x) (i32.const 1)))
            (br $next)))
        (if (i32.ne (local.get $a) (local.get $b)) (then
          (f64.store offset=12352 (i32.shl (local.get $b) (i32.const 3))
            (f64.load offset=12352 (i32.shl (local.get $a) (i32.const 3))))
          (f64.store offset=12352 (i32.shl (local.get $a) (i32.const 3)) (local.get $c))
          (local.set $i (i32.shl (local.get $a) (i32.const 2)))
          (local.set $j (i32.shl (local.get $b) (i32.const 2)))
          (local.set $q (i32.load offset=10304 (local.get $i)))
          (i32.store offset=10304 (local.get $i) (i32.load offset=10304 (local.get $j)))
          (i32.store offset=10304 (local.get $j) (local.get $q))
          (local.set $q (i32.load offset=11328 (local.get $i)))
          (i32.store offset=11328 (local.get $i) (i32.load offset=11328 (local.get $j)))
          (i32.store offset=11328 (local.get $j) (local.get $q))))
        (local.set $a (i32.add (local.get $a) (i32.const 1)))
        (br $first)))
    (local.get $k))

  (func $keep (param $at i32) (param $film i32) (param $of i32) (result i32)
    (local $p i32)
    (local.set $p (i32.add (global.get $w_seg) (i32.mul (global.get $segs) (i32.const 6))))
    (i32.store16 (local.get $p) (local.get $at))
    (i32.store16 offset=2 (local.get $p) (local.get $film))
    (i32.store16 offset=4 (local.get $p) (local.get $of))
    (global.set $segs (i32.add (global.get $segs) (i32.const 1)))
    (i32.sub (global.get $segs) (i32.const 1)))

  ;; (What film the $i'th way has shown in the last $again frames, the frame $w at
  ;; $then: from which to which, eight stretches of it at most.)
  (func $shown (param $i i32) (param $seg i32) (param $then i32)
    (local $p i32) (local $end i32) (local $s i32) (local $at i32) (local $film i32)
    (local $from i32) (local $since i32)
    (local.set $p (i32.shl (local.get $i) (i32.const 6)))
    (local.set $end (i32.add (local.get $p) (i32.const 64)))
    (local.set $since (i32.sub (local.get $then) (global.get $again)))
    (block $done
      (loop $next
        (br_if $done (i32.ge_u (local.get $p) (local.get $end)))
        (if (i32.or (i32.eq (local.get $seg) (i32.const 0xffff))
          (i32.lt_s (local.get $then) (local.get $since))) (then
          (i32.store offset=16064 (local.get $p) (i32.const 1))
          (i32.store offset=16068 (local.get $p) (i32.const 0)))
        (else
          (local.set $s (i32.add (global.get $w_seg) (i32.mul (local.get $seg) (i32.const 6))))
          (local.set $at (i32.load16_u (local.get $s)))
          (local.set $film (i32.load16_u offset=2 (local.get $s)))
          (local.set $from (select (local.get $at) (local.get $since)
            (i32.gt_s (local.get $at) (local.get $since))))
          (i32.store offset=16064 (local.get $p) (i32.sub
            (i32.add (local.get $film) (i32.sub (local.get $from) (local.get $at)))
            (global.get $beside)))
          (i32.store offset=16068 (local.get $p) (i32.add
            (i32.add (local.get $film) (i32.sub (local.get $then) (local.get $at)))
            (global.get $beside)))
          (local.set $then (local.get $at))
          (local.set $seg (i32.load16_u offset=4 (local.get $s)))))
        (local.set $p (i32.add (local.get $p) (i32.const 8)))
        (br $next))))
  (func $again (param $i i32) (param $w i32) (result i32)
    (local $p i32) (local $end i32)
    (local.set $p (i32.shl (local.get $i) (i32.const 6)))
    (local.set $end (i32.add (local.get $p) (i32.const 64)))
    (loop $next
      (if (i32.and (i32.ge_s (local.get $w) (i32.load offset=16064 (local.get $p)))
        (i32.le_s (local.get $w) (i32.load offset=16068 (local.get $p))))
        (then (return (i32.const 1))))
      (local.set $p (i32.add (local.get $p) (i32.const 8)))
      (br_if $next (i32.lt_u (local.get $p) (local.get $end))))
    (i32.const 0))

  ;; (Over to other film, from the best few so far - of the row $now, those at $to
  ;; made already: how many there are with these.)
  (func $over (param $now i32) (param $to i32) (param $count i32) (param $made i32)
    (param $has i32) (param $change f64) (param $turns f64) (param $under i32)
    (param $then i32) (result i32)
    (local $from i32) (local $i i32) (local $w i32) (local $mir i32) (local $own i32)
    (local $p i32) (local $q i32) (local $lo v128) (local $hi v128) (local $v v128)
    (local $m i32) (local $c i32) (local $faces i32) (local $least f64) (local $which i32)
    (local $so f64)
    (local.set $from (select (local.get $count) (global.get $from)
      (i32.lt_s (local.get $count) (global.get $from))))
    (block $done
      (loop $best
        (br_if $done (i32.ge_s (local.get $i) (local.get $from)))
        (local.set $w (i32.load offset=10304
          (i32.shl (i32.add (local.get $now) (local.get $i)) (i32.const 2))))
        (call $shown (local.get $i) (i32.load offset=11328
          (i32.shl (i32.add (local.get $now) (local.get $i)) (i32.const 2)))
          (local.get $then))
        (local.set $mir (i32.ge_u (local.get $w) (global.get $N)))
        (local.set $own (i32.sub (local.get $w) (i32.mul (local.get $mir) (global.get $N))))
        (local.set $p (i32.load8_u (i32.add (global.get $w_left) (local.get $own))))
        (local.set $own (i32.add (local.get $own)
          (select (local.get $p) (i32.const 2) (i32.lt_u (local.get $p) (i32.const 2)))))
        (local.set $v (v128.load (i32.add (global.get $w_next) (i32.shl (local.get $own) (i32.const 4)))))
        (local.set $lo (i16x8.extend_low_i8x16_s (local.get $v)))
        (local.set $hi (i16x8.extend_high_i8x16_s (local.get $v)))
        ;; (Mine, and in a mirror: the other row of eight.)
        (local.set $p (i32.add (i32.shl (local.get $mir) (i32.const 8)) (i32.shl (local.get $i) (i32.const 5))))
        (local.set $q (i32.add (i32.shl (i32.sub (i32.const 1) (local.get $mir)) (i32.const 8))
          (i32.shl (local.get $i) (i32.const 5))))
        (v128.store offset=15296 (local.get $p) (local.get $lo))
        (v128.store offset=15312 (local.get $p) (local.get $hi))
        (v128.store offset=15296 (local.get $q) (i16x8.mul (local.get $lo) (v128.load (i32.const 8352))))
        (v128.store offset=15312 (local.get $q) (i16x8.mul (local.get $hi) (v128.load (i32.const 8368))))
        (i32.store offset=15808 (i32.shl (local.get $i) (i32.const 2))
          (if (result i32) (local.get $has)
            (then (call $facing (local.get $own) (local.get $mir)))
            (else (i32.const 0))))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $best)))
    (local.set $m (call $look (local.get $under)))
    (block $all
      (loop $film
        (br_if $all (i32.ge_s (local.get $c) (local.get $m)))
        (local.set $w (i32.load offset=14400 (i32.shl (local.get $c) (i32.const 2))))
        (local.set $mir (i32.ge_u (local.get $w) (global.get $N)))
        (local.set $own (i32.sub (local.get $w) (i32.mul (local.get $mir) (global.get $N))))
        (if (local.get $has) (then
          (local.set $faces (call $facing (local.get $own) (local.get $mir)))))
        (local.set $v (v128.load (i32.add (global.get $w_next) (i32.shl (local.get $own) (i32.const 4)))))
        (local.set $least (f64.const 1e9))
        (local.set $which (i32.const 0))
        (local.set $i (i32.const 0))
        (block $tried
          (loop $of
            (br_if $tried (i32.ge_s (local.get $i) (local.get $from)))
            (local.set $p (i32.add (i32.shl (local.get $mir) (i32.const 8)) (i32.shl (local.get $i) (i32.const 5))))
            (local.set $lo (i16x8.sub (v128.load offset=15296 (local.get $p)) (i16x8.extend_low_i8x16_s (local.get $v))))
            (local.set $hi (i16x8.sub (v128.load offset=15312 (local.get $p)) (i16x8.extend_high_i8x16_s (local.get $v))))
            (local.set $so (f64.add (f64.add (f64.add
              (f64.load offset=12352 (i32.shl (i32.add (local.get $now) (local.get $i)) (i32.const 3)))
              (local.get $change))
              (f64.mul (local.get $turns) (f64.convert_i32_s (call $off2 (call $round
                (i32.sub (local.get $faces)
                  (i32.load offset=15808 (i32.shl (local.get $i) (i32.const 2)))))))))
              (f64.mul (f64.convert_i32_s (call $sum (i32x4.add
                (i32x4.dot_i16x8_s (local.get $lo) (local.get $lo))
                (i32x4.dot_i16x8_s (local.get $hi) (local.get $hi))))) (f64.load (i32.const 136)))))
            ;; (None it has only just shown.)
            (if (i32.and (f64.lt (local.get $so) (local.get $least))
              (i32.eqz (call $again (local.get $i) (local.get $w)))) (then
              (local.set $least (local.get $so))
              (local.set $which (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $of)))
        (local.set $p (i32.add (local.get $to) (local.get $made)))
        (i32.store offset=10304 (i32.shl (local.get $p) (i32.const 2)) (local.get $w))
        (f64.store offset=12352 (i32.shl (local.get $p) (i32.const 3))
          (f64.add (local.get $least) (f64.mul (f64.convert_i32_s
            (i32.load offset=14784 (i32.shl (local.get $c) (i32.const 2)))) (global.get $unit))))
        (i32.store offset=11328 (i32.shl (local.get $p) (i32.const 2))
          (i32.sub (i32.const -1) (local.get $which)))
        (local.set $made (i32.add (local.get $made) (i32.const 1)))
        (local.set $c (i32.add (local.get $c) (i32.const 1)))
        (br $film)))
    (local.get $made))

  (func (export "run") (param $n i32) (param $beats i32) (result i32)
    (local $b i32) (local $then i32) (local $at i32) (local $turn i32) (local $f f64)
    (local $has i32) (local $was i32) (local $beat f64) (local $turns f64) (local $yaw f64)
    (local $change f64) (local $now i32) (local $to i32) (local $count i32) (local $i i32)
    (local $alive i32) (local $best f64) (local $worst f64) (local $well f64) (local $made i32)
    (local $w i32) (local $mir i32) (local $own i32) (local $u f64) (local $c f64) (local $p i32)
    (global.set $w_film (i32.load (i32.const 0)))
    (global.set $w_next (i32.load (i32.const 4)))
    (global.set $w_order (i32.load (i32.const 8)))
    (global.set $w_place (i32.load (i32.const 12)))
    (global.set $w_of (i32.load (i32.const 16)))
    (global.set $w_left (i32.load (i32.const 20)))
    (global.set $w_start (i32.load (i32.const 24)))
    (global.set $w_group (i32.load (i32.const 28)))
    (global.set $w_centers (i32.load (i32.const 32)))
    (global.set $w_own (i32.load (i32.const 36)))
    (global.set $w_x (i32.load (i32.const 40)))
    (global.set $w_y (i32.load (i32.const 44)))
    (global.set $w_yaw (i32.load (i32.const 48)))
    (global.set $w_goal (i32.load (i32.const 52)))
    (global.set $w_told (i32.load (i32.const 56)))
    (global.set $w_line (i32.load (i32.const 60)))
    (global.set $w_hoopF (i32.load (i32.const 64)))
    (global.set $w_hoopS (i32.load (i32.const 68)))
    (global.set $w_low (i32.load (i32.const 72)))
    (global.set $w_lowBy (i32.load (i32.const 76)))
    (global.set $w_beat (i32.load (i32.const 80)))
    (global.set $w_ball (i32.load (i32.const 84)))
    (global.set $w_turns (i32.load (i32.const 88)))
    (global.set $w_lean (i32.load (i32.const 92)))
    (global.set $w_seg (i32.load (i32.const 96)))
    (global.set $unit (f64.load (i32.const 128)))
    (global.set $never (i32.trunc_sat_f64_s (f64.div (f64.load (i32.const 160)) (global.get $unit))))
    (global.set $N (i32.load (i32.const 256)))
    (global.set $groups (i32.load (i32.const 260)))
    (global.set $beam (i32.load (i32.const 264)))
    (global.set $from (i32.load (i32.const 268)))
    (global.set $most (i32.load (i32.const 272)))
    (global.set $near (i32.load (i32.const 276)))
    (global.set $each (i32.load (i32.const 280)))
    (global.set $leanBy (i32.load (i32.const 284)))
    (global.set $dear (i32.load (i32.const 288)))
    (global.set $again (i32.load (i32.const 292)))
    (global.set $beside (i32.load (i32.const 296)))
    (global.set $segs (i32.const 0))
    (global.set $goal (i32.const 0))
    (global.set $line (i32.const 0))
    (global.set $told (i32.const 0))
    (global.set $lineBy (i32.const 0))
    (local.set $was (i32.const -1))
    (block $end
      (loop $on
        (br_if $end (i32.ge_s (local.get $b) (local.get $beats)))
        (local.set $then (i32.shl (local.get $b) (i32.const 1)))
        (if (i32.gt_s (local.get $then) (i32.sub (local.get $n) (i32.const 1)))
          (then (local.set $then (i32.sub (local.get $n) (i32.const 1)))))
        (local.set $at (i32.add (local.get $then) (i32.const 15)))
        (local.set $turn (i32.add (global.get $w_turns) (i32.shl (local.get $b) (i32.const 4))))
        (call $says (local.get $at) (global.get $w_yaw) (local.get $turn) (i32.const 10176) (i32.const 1))
        (local.set $p (i32.shl (local.get $at) (i32.const 2)))
        (global.set $low (i32.trunc_sat_f64_s (call $nearest (f64.mul
          (f64.promote_f32 (f32.load (i32.add (global.get $w_low) (local.get $p))))
          (f64.load (i32.const 192))))))
        (local.set $f (f64.promote_f32 (f32.load (i32.add (global.get $w_lowBy) (local.get $p)))))
        (global.set $lowBy (i32.trunc_sat_f64_s (f64.min (f64.const 2000) (call $nearest
          (f64.mul (f64.mul (local.get $f) (local.get $f)) (f64.load (i32.const 200)))))))
        (global.set $room (i32.add (global.get $w_lean) (i32.mul (local.get $b) (i32.const 24))))
        (local.set $has (i32.load8_u (i32.add (global.get $w_ball) (local.get $at))))
        (local.set $beat (f64.promote_f32 (f32.load (i32.add (global.get $w_beat) (local.get $p)))))
        (local.set $turns (f64.const 0))
        (if (local.get $has) (then
          (call $says (local.get $at) (global.get $w_goal) (i32.add (local.get $turn) (i32.const 8))
            (i32.const 10240) (i32.const 0))
          (local.set $yaw (f64.promote_f32 (f32.load (i32.add (global.get $w_yaw) (local.get $p)))))
          (local.set $f (f64.promote_f32 (f32.load (i32.add (global.get $w_told) (local.get $p)))))
          (global.set $goal (call $round (i32.trunc_sat_f64_s (call $nearest (f64.div (f64.sub
            (f64.promote_f32 (f32.load (i32.add (global.get $w_goal) (local.get $p)))) (local.get $yaw))
            (f64.load (i32.const 224)))))))
          (global.set $line (call $round (i32.trunc_sat_f64_s (call $nearest (f64.div (f64.sub
            (f64.promote_f32 (f32.load (i32.add (global.get $w_line) (local.get $p)))) (local.get $yaw))
            (f64.load (i32.const 224)))))))
          (global.set $told (i32.trunc_sat_f64_s (call $nearest
            (f64.mul (local.get $f) (f64.load (i32.const 208))))))
          (global.set $lineBy (if (result i32) (i32.eq (i32.and (local.get $has) (i32.const -2)) (i32.const 6))
            (then (i32.trunc_sat_f64_s (call $nearest (f64.load (i32.const 216)))))
            (else (i32.const 0))))
          (local.set $turns (f64.mul (f64.load (i32.const 176))
            (f64.sub (f64.const 1) (local.get $f))))))
        (if (i32.or (local.get $has) (i32.ne (local.get $was) (i32.const 0))) (then
          (local.set $was (local.get $has))
          (call $table (local.get $has) (local.get $beat))))
        (local.set $change (f64.load (i32.const 144)))
        (local.set $p (i32.shl (local.get $has) (i32.const 4)))
        (if (i32.and (f64.gt (local.get $beat) (f64.load offset=384 (local.get $p)))
          (f64.lt (local.get $beat) (f64.load offset=392 (local.get $p))))
          (then (local.set $change (f64.add (local.get $change) (f64.load (i32.const 152))))))
        (local.set $to (i32.sub (i32.const 128) (local.get $now)))
        (block $beat
          (if (i32.eqz (local.get $b)) (then
            (local.set $count (call $look (i32.const 0x7fffffff)))
            (local.set $i (i32.const 0))
            (block $all
              (loop $first
                (br_if $all (i32.ge_s (local.get $i) (local.get $count)))
                (local.set $w (i32.load offset=14400 (i32.shl (local.get $i) (i32.const 2))))
                (local.set $p (i32.add (local.get $to) (local.get $i)))
                (i32.store offset=10304 (i32.shl (local.get $p) (i32.const 2)) (local.get $w))
                (f64.store offset=12352 (i32.shl (local.get $p) (i32.const 3))
                  (f64.mul (f64.convert_i32_s (i32.load offset=14784 (i32.shl (local.get $i) (i32.const 2))))
                    (global.get $unit)))
                (i32.store offset=11328 (i32.shl (local.get $p) (i32.const 2))
                  (call $keep (i32.const 0) (local.get $w) (i32.const 0xffff)))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br $first)))
            (local.set $count (call $least (local.get $count) (local.get $to)))
            (br $beat)))
          ;; (On in the film each is on.)
          (local.set $alive (i32.const 0))
          (local.set $best (f64.const 1e9))
          (local.set $worst (f64.const 0))
          (local.set $well (f64.const 0))
          (local.set $i (i32.const 0))
          (block $all
            (loop $way
              (br_if $all (i32.ge_s (local.get $i) (local.get $count)))
              (local.set $p (i32.add (local.get $now) (local.get $i)))
              (local.set $w (i32.load offset=10304 (i32.shl (local.get $p) (i32.const 2))))
              (local.set $mir (i32.ge_u (local.get $w) (global.get $N)))
              (local.set $own (i32.sub (local.get $w) (i32.mul (local.get $mir) (global.get $N))))
              (if (i32.ge_u (i32.load8_u (i32.add (global.get $w_left) (local.get $own))) (i32.const 3)) (then
                (local.set $u (f64.mul (f64.convert_i32_s (call $fits
                  (i32.load16_u offset=4 (i32.add (global.get $w_place) (i32.shl (local.get $own) (i32.const 1))))
                  (local.get $mir))) (global.get $unit)))
                (local.set $c (f64.add
                  (f64.load offset=12352 (i32.shl (local.get $p) (i32.const 3))) (local.get $u)))
                (local.set $made (i32.add (local.get $to) (local.get $alive)))
                (i32.store offset=10304 (i32.shl (local.get $made) (i32.const 2))
                  (i32.add (local.get $w) (i32.const 2)))
                (f64.store offset=12352 (i32.shl (local.get $made) (i32.const 3)) (local.get $c))
                (i32.store offset=11328 (i32.shl (local.get $made) (i32.const 2))
                  (i32.load offset=11328 (i32.shl (local.get $p) (i32.const 2))))
                (local.set $worst (f64.max (local.get $worst) (local.get $c)))
                (if (f64.lt (local.get $c) (local.get $best)) (then
                  (local.set $best (local.get $c))
                  (local.set $well (local.get $u))))
                (local.set $alive (i32.add (local.get $alive) (i32.const 1)))))
              (local.set $i (i32.add (local.get $i) (i32.const 1)))
              (br $way)))
          (local.set $made (local.get $alive))
          (if (i32.or
            (i32.or (i32.eqz (local.get $alive)) (f64.ge (local.get $well) (f64.load (i32.const 160))))
            (i32.and (i32.eqz (i32.rem_u (local.get $b) (global.get $each)))
              (i32.or (f64.gt (local.get $well) (f64.load (i32.const 168)))
                (i32.eqz (i32.rem_u (local.get $b) (i32.shl (global.get $each) (i32.const 1)))))))
            (then
              ;; (Enough of them on already: only film that could still be among the
              ;; best few, come to from the best of them.)
              (local.set $made (call $over (local.get $now) (local.get $to) (local.get $count)
                (local.get $made) (local.get $has) (local.get $change) (local.get $turns)
                (if (result i32) (i32.lt_s (local.get $alive) (global.get $beam))
                  (then (i32.const 0x7fffffff))
                  (else (i32.trunc_sat_f64_s (f64.div (f64.sub (f64.sub (local.get $worst)
                    (f64.load offset=12352 (i32.shl (local.get $now) (i32.const 3)))) (local.get $change))
                    (global.get $unit)))))
                (local.get $then)))))
          (local.set $count (call $least (local.get $made) (local.get $to)))
          (local.set $i (i32.const 0))
          (block $kept
            (loop $new
              (br_if $kept (i32.ge_s (local.get $i) (local.get $count)))
              (local.set $p (i32.shl (i32.add (local.get $to) (local.get $i)) (i32.const 2)))
              (local.set $w (i32.load offset=11328 (local.get $p)))
              (if (i32.lt_s (local.get $w) (i32.const 0)) (then
                (i32.store offset=11328 (local.get $p) (call $keep (local.get $then)
                  (i32.load offset=10304 (local.get $p))
                  (i32.load offset=11328 (i32.shl (i32.sub (i32.sub (local.get $now) (i32.const 1))
                    (local.get $w)) (i32.const 2)))))))
              (local.set $i (i32.add (local.get $i) (i32.const 1)))
              (br $new))))
        (local.set $now (local.get $to))
        (local.set $b (i32.add (local.get $b) (i32.const 1)))
        (br $on)))
    (local.set $w (i32.load offset=11328 (i32.shl (local.get $now) (i32.const 2))))
    (f64.store (i32.const 12352) (f64.load offset=12352 (i32.shl (local.get $now) (i32.const 3))))
    (local.get $w)))
