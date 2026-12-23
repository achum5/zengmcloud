;; THE NETS' ONE SUM (see nets.ts's lin): out = x W + b, relu'd or not, in
;; float32 four lanes at a time, for `rows` rows of x at once - and the mover
;; whole, for all who choose at one tenth, on top of it. Byte addresses into
;; the one memory. Only the rows of W where x is not 0, four at a time; each
;; lane ((x0 w0 + x1 w1) + x2 w2) + x3 w3 then added to out - every step a
;; float32 rounding, so nets.ts's plain version (for a browser without these)
;; comes to the same bits.
;;
;; W lies 16 of its columns after another (nets.ts's `packed`; the last of
;; them, and b, filled up with 0s): nin rows of the first 16, then of the next.
;; So 16 numbers of out are worked out in one go, never leaving the registers,
;; and the 24 KB of W they take are read from memory for the first row of x and
;; are still at hand for the rest: the weights are 4 MB, more than a phone's
;; nearest memory holds, and fetching them was half of what the nets took. out
;; lies in rows of nout filled up to 16s too.
;;
;; The weights are in a memory no script ever opens: x comes in from the
;; small one of linRoom.wat and out goes back to it, 16 bytes at a time by
;; that module's own get and put. Safari's engine counts a memory a script has
;; opened twice over (the memory, and the buffer on it), and lets a worker's
;; heap grow to some three times what it counts before it clears through it:
;; the weights' 7 MB counted as 14 were 20 MB more of each builder on a phone.
;; Assembled by wabt's wat2wasm (SIMD on), into lin.wasm.ts.
(module
  (import "room" "get" (func $get (param i32) (result v128)))
  (import "room" "put" (func $put (param i32) (param v128)))
  (memory 1)
  (func (export "grow") (param $pages i32)
    (drop (memory.grow (local.get $pages))))
  ;; n bytes (up to the next 16) from the room into here - x, and, as they
  ;; are loaded, the weights - and out of here into it.
  (func $take (export "take") (param $to i32) (param $from i32) (param $n i32)
    (local $end i32)
    (local.set $end (i32.add (local.get $to) (local.get $n)))
    (block $done
      (loop $l
        (br_if $done (i32.ge_u (local.get $to) (local.get $end)))
        (v128.store (local.get $to) (call $get (local.get $from)))
        (local.set $to (i32.add (local.get $to) (i32.const 16)))
        (local.set $from (i32.add (local.get $from) (i32.const 16)))
        (br $l))))
  (func $give (param $to i32) (param $from i32) (param $n i32)
    (local $end i32)
    (local.set $end (i32.add (local.get $to) (local.get $n)))
    (block $done
      (loop $l
        (br_if $done (i32.ge_u (local.get $to) (local.get $end)))
        (call $put (local.get $to) (v128.load (local.get $from)))
        (local.set $to (i32.add (local.get $to) (i32.const 16)))
        (local.set $from (i32.add (local.get $from) (i32.const 16)))
        (br $l))))
  ;; The sum for one row of x, x from the room (at $rx) and out to it (at $ro).
  (func (export "lin")
    (param $w i32) (param $b i32) (param $nin i32) (param $nout i32)
    (param $x i32) (param $out i32) (param $nz i32) (param $relu i32)
    (param $rx i32) (param $ro i32)
    (call $take (local.get $x) (local.get $rx)
      (i32.shl (local.get $nin) (i32.const 2)))
    (call $sum (local.get $w) (local.get $b) (local.get $nin) (local.get $nout)
      (local.get $x) (local.get $out) (local.get $nz) (local.get $relu)
      (i32.const 1))
    (call $give (local.get $ro) (local.get $out)
      (i32.shl (local.get $nout) (i32.const 2))))
  ;; THE MOVER, for $men men at once (see nets.ts's moverLogits, which has it
  ;; written plainly: the same sums in the same order). $tab: its layers, each
  ;; its w, b, nin and nout - the two each other man goes through, the trunk's
  ;; first, its $res more, the last. In the room at $rx each man's row: what he
  ;; sees of himself ($nme numbers), then of each of the $others others, then
  ;; for each of them 1 a mate's, 0 not. Out to it at $ro, a row of scores a
  ;; man. $x, $out and $nz as above, $to room for what goes from one layer to
  ;; the next.
  (func (export "mover")
    (param $tab i32) (param $res i32) (param $men i32) (param $others i32)
    (param $nme i32) (param $x i32) (param $out i32) (param $nz i32)
    (param $to i32) (param $rx i32) (param $ro i32)
    (local $row i32) (local $q i32) (local $at i32) (local $e1 i32)
    (local $we i32) (local $ins i32) (local $in i32) (local $a i32)
    (local $b i32) (local $n i32) (local $j i32)
    (local.set $row (i32.shl (i32.add (local.get $nme) (i32.mul (local.get $others)
      (i32.add (i32.load offset=8 (local.get $tab)) (i32.const 1)))) (i32.const 2)))
    (call $take (local.get $x) (local.get $rx)
      (i32.mul (local.get $row) (local.get $men)))
    (local.set $we (i32.shl (i32.load offset=12 (local.get $tab)) (i32.const 2)))
    (local.set $e1 (i32.add (local.get $to)
      (i32.mul (local.get $we) (local.get $others))))
    (local.set $ins (i32.add (local.get $e1)
      (i32.mul (local.get $we) (local.get $others))))
    (local.set $in (local.get $ins))
    (local.set $at (local.get $x))
    ;; Each man's others, and what comes of them all: his row into the trunk.
    (loop $man
      (memory.copy (local.get $in) (local.get $at)
        (i32.shl (local.get $nme) (i32.const 2)))
      (local.set $in (i32.add (local.get $in) (i32.shl (local.get $nme) (i32.const 2))))
      (local.set $at (i32.add (local.get $at) (i32.shl (local.get $nme) (i32.const 2))))
      (call $layer (local.get $tab) (local.get $at) (local.get $to)
        (local.get $nz) (i32.const 1) (local.get $others))
      (call $layer (i32.add (local.get $tab) (i32.const 16)) (local.get $to)
        (local.get $e1) (local.get $nz) (i32.const 1) (local.get $others))
      (local.set $at (i32.add (local.get $at) (i32.shl (i32.mul (local.get $others)
        (i32.load offset=8 (local.get $tab))) (i32.const 2))))
      (call $pool (local.get $e1) (local.get $at) (local.get $others)
        (local.get $we) (local.get $in))
      (local.set $in (i32.add (local.get $in) (i32.shl (local.get $we) (i32.const 2))))
      (local.set $at (i32.add (local.get $at) (i32.shl (local.get $others) (i32.const 2))))
      (br_if $man (i32.lt_u (local.tee $q (i32.add (local.get $q) (i32.const 1)))
        (local.get $men))))
    ;; The trunk: its first, then each of the rest added to what went in.
    (local.set $tab (i32.add (local.get $tab) (i32.const 32)))
    (local.set $a (local.get $x))
    (local.set $b (i32.add (local.get $ins) (i32.and (i32.add (i32.const 15)
      (i32.shl (i32.mul (local.get $men) (i32.load offset=8 (local.get $tab)))
        (i32.const 2))) (i32.const -16))))
    (local.set $n (i32.shl (i32.mul (local.get $men)
      (i32.load offset=12 (local.get $tab))) (i32.const 2)))
    (call $layer (local.get $tab) (local.get $ins) (local.get $a)
      (local.get $nz) (i32.const 1) (local.get $men))
    (block $done
      (loop $more
        (local.set $tab (i32.add (local.get $tab) (i32.const 16)))
        (br_if $done (i32.eqz (local.get $res)))
        (local.set $res (i32.sub (local.get $res) (i32.const 1)))
        (call $layer (local.get $tab) (local.get $a) (local.get $b)
          (local.get $nz) (i32.const 1) (local.get $men))
        (local.set $j (i32.const 0))
        (loop $add
          (v128.store (i32.add (local.get $a) (local.get $j))
            (f32x4.add (v128.load (i32.add (local.get $b) (local.get $j)))
              (v128.load (i32.add (local.get $a) (local.get $j)))))
          (br_if $add (i32.lt_u (local.tee $j (i32.add (local.get $j) (i32.const 16)))
            (local.get $n))))
        (br $more)))
    (call $layer (local.get $tab) (local.get $a) (local.get $out)
      (local.get $nz) (i32.const 0) (local.get $men))
    (call $give (local.get $ro) (local.get $out)
      (i32.shl (i32.mul (local.get $men) (i32.load offset=12 (local.get $tab)))
        (i32.const 2))))
  (func $layer (param $l i32) (param $x i32) (param $out i32) (param $nz i32)
    (param $relu i32) (param $rows i32)
    (call $sum (i32.load (local.get $l)) (i32.load offset=4 (local.get $l))
      (i32.load offset=8 (local.get $l)) (i32.load offset=12 (local.get $l))
      (local.get $x) (local.get $out) (local.get $nz) (local.get $relu)
      (local.get $rows)))
  ;; The $n others' rows of $we bytes at $x put together, mates and opponents
  ;; apart ($same): the sum of the mates', the most of any, then the same of the
  ;; opponents'. (The most of nobody: -1000 - see moverLogits.)
  (func $pool (param $x i32) (param $same i32) (param $n i32) (param $we i32)
    (param $out i32)
    (local $side i32) (local $j i32) (local $k i32) (local $any i32)
    (local $sum v128) (local $most v128) (local $v v128)
    (loop $each
      (local.set $j (i32.const 0))
      (loop $lanes
        (local.set $sum (v128.const f32x4 0 0 0 0))
        (local.set $most (v128.const f32x4 -1e9 -1e9 -1e9 -1e9))
        (local.set $any (i32.const 0))
        (local.set $k (i32.const 0))
        (loop $other
          (if (i32.ne (local.get $side) (f32.gt (f32.load (i32.add (local.get $same)
              (i32.shl (local.get $k) (i32.const 2)))) (f32.const 0.5)))
            (then
              (local.set $v (v128.load (i32.add (i32.add (local.get $x) (local.get $j))
                (i32.mul (local.get $k) (local.get $we)))))
              (local.set $sum (f32x4.add (local.get $sum) (local.get $v)))
              (local.set $most (f32x4.pmax (local.get $most) (local.get $v)))
              (local.set $any (i32.const 1))))
          (br_if $other (i32.lt_u (local.tee $k (i32.add (local.get $k) (i32.const 1)))
            (local.get $n))))
        (if (i32.eqz (local.get $any))
          (then (local.set $most (v128.const f32x4 -1000 -1000 -1000 -1000))))
        (v128.store (i32.add (local.get $out) (local.get $j)) (local.get $sum))
        (v128.store (i32.add (i32.add (local.get $out) (local.get $we)) (local.get $j))
          (local.get $most))
        (br_if $lanes (i32.lt_u (local.tee $j (i32.add (local.get $j) (i32.const 16)))
          (local.get $we))))
      (local.set $out (i32.add (local.get $out) (i32.shl (local.get $we) (i32.const 1))))
      (br_if $each (i32.lt_u (local.tee $side (i32.add (local.get $side) (i32.const 1)))
        (i32.const 2)))))
  ;; out = x W + b for $rows rows of x (each of nin, one after another).
  (func $sum
    (param $w i32) (param $b i32) (param $nin i32) (param $nout i32)
    (param $x i32) (param $out i32) (param $nz i32) (param $relu i32)
    (param $rows i32)
    (local $i i32) (local $k i32) (local $p i32) (local $e i32) (local $end i32)
    (local $r i32) (local $v f32) (local $nstride i32) (local $ostride i32)
    (local $at i32) (local $pstride i32) (local $wend i32) (local $n i32)
    (local $r0 i32) (local $r1 i32) (local $r2 i32) (local $r3 i32)
    (local $v0 v128) (local $v1 v128) (local $v2 v128) (local $v3 v128)
    (local $a0 v128) (local $a1 v128) (local $a2 v128) (local $a3 v128)
    (local $z v128)
    (local.set $nstride (i32.shl (i32.add (local.get $nin) (i32.const 1)) (i32.const 3)))
    (local.set $pstride (i32.shl (local.get $nin) (i32.const 6)))
    (local.set $ostride (i32.shl (i32.and (i32.add (local.get $nout) (i32.const 15)) (i32.const -16)) (i32.const 2)))
    ;; What is not 0 of each row of x: where they end, then for each how far
    ;; into 16 columns its row of W is, and it.
    (local.set $at (local.get $nz))
    (loop $row
      (local.set $k (i32.add (local.get $at) (i32.const 8)))
      (local.set $i (i32.const 0))
      (loop $scan
        (local.set $v (f32.load (local.get $x)))
        (i32.store (local.get $k) (local.get $i))
        (f32.store offset=4 (local.get $k) (local.get $v))
        (local.set $k (i32.add (local.get $k)
          (i32.shl (f32.ne (local.get $v) (f32.const 0)) (i32.const 3))))
        (local.set $x (i32.add (local.get $x) (i32.const 4)))
        (br_if $scan (i32.lt_u (local.tee $i (i32.add (local.get $i) (i32.const 64)))
          (local.get $pstride))))
      (i32.store (local.get $at) (local.get $k))
      (local.set $at (i32.add (local.get $at) (local.get $nstride)))
      (br_if $row (i32.lt_u (local.tee $r (i32.add (local.get $r) (i32.const 1)))
        (local.get $rows))))
    ;; 16 columns of W at a time, for each row of x.
    (loop $panel
      (local.set $r (i32.const 0))
      (local.set $at (local.get $nz))
      (local.set $e (i32.add (local.get $out) (local.get $p)))
      (loop $row
        (local.set $a0 (v128.load (local.get $b)))
        (local.set $a1 (v128.load offset=16 (local.get $b)))
        (local.set $a2 (v128.load offset=32 (local.get $b)))
        (local.set $a3 (v128.load offset=48 (local.get $b)))
        (local.set $k (i32.add (local.get $at) (i32.const 8)))
        (local.set $end (i32.load (local.get $at)))
        (local.set $n (i32.add (local.get $k) (i32.and (i32.sub (local.get $end) (local.get $k)) (i32.const -32))))
        ;; Four rows of W at a time.
        (block $d4
          (br_if $d4 (i32.ge_u (local.get $k) (local.get $n)))
          (loop $l4
            (local.set $r0 (i32.add (local.get $w) (i32.load (local.get $k))))
            (local.set $r1 (i32.add (local.get $w) (i32.load offset=8 (local.get $k))))
            (local.set $r2 (i32.add (local.get $w) (i32.load offset=16 (local.get $k))))
            (local.set $r3 (i32.add (local.get $w) (i32.load offset=24 (local.get $k))))
            (local.set $v0 (v128.load32_splat offset=4 (local.get $k)))
            (local.set $v1 (v128.load32_splat offset=12 (local.get $k)))
            (local.set $v2 (v128.load32_splat offset=20 (local.get $k)))
            (local.set $v3 (v128.load32_splat offset=28 (local.get $k)))
            (local.set $a0 (f32x4.add (local.get $a0)
              (f32x4.add (f32x4.add (f32x4.add
                (f32x4.mul (local.get $v0) (v128.load (local.get $r0)))
                (f32x4.mul (local.get $v1) (v128.load (local.get $r1))))
                (f32x4.mul (local.get $v2) (v128.load (local.get $r2))))
                (f32x4.mul (local.get $v3) (v128.load (local.get $r3))))))
            (local.set $a1 (f32x4.add (local.get $a1)
              (f32x4.add (f32x4.add (f32x4.add
                (f32x4.mul (local.get $v0) (v128.load offset=16 (local.get $r0)))
                (f32x4.mul (local.get $v1) (v128.load offset=16 (local.get $r1))))
                (f32x4.mul (local.get $v2) (v128.load offset=16 (local.get $r2))))
                (f32x4.mul (local.get $v3) (v128.load offset=16 (local.get $r3))))))
            (local.set $a2 (f32x4.add (local.get $a2)
              (f32x4.add (f32x4.add (f32x4.add
                (f32x4.mul (local.get $v0) (v128.load offset=32 (local.get $r0)))
                (f32x4.mul (local.get $v1) (v128.load offset=32 (local.get $r1))))
                (f32x4.mul (local.get $v2) (v128.load offset=32 (local.get $r2))))
                (f32x4.mul (local.get $v3) (v128.load offset=32 (local.get $r3))))))
            (local.set $a3 (f32x4.add (local.get $a3)
              (f32x4.add (f32x4.add (f32x4.add
                (f32x4.mul (local.get $v0) (v128.load offset=48 (local.get $r0)))
                (f32x4.mul (local.get $v1) (v128.load offset=48 (local.get $r1))))
                (f32x4.mul (local.get $v2) (v128.load offset=48 (local.get $r2))))
                (f32x4.mul (local.get $v3) (v128.load offset=48 (local.get $r3))))))
            (br_if $l4 (i32.lt_u (local.tee $k (i32.add (local.get $k) (i32.const 32))) (local.get $n)))))
        ;; The rest a row of W at a time.
        (block $d1
          (br_if $d1 (i32.ge_u (local.get $k) (local.get $end)))
          (loop $l1
            (local.set $r0 (i32.add (local.get $w) (i32.load (local.get $k))))
            (local.set $v0 (v128.load32_splat offset=4 (local.get $k)))
            (local.set $a0 (f32x4.add (local.get $a0) (f32x4.mul (local.get $v0) (v128.load (local.get $r0)))))
            (local.set $a1 (f32x4.add (local.get $a1) (f32x4.mul (local.get $v0) (v128.load offset=16 (local.get $r0)))))
            (local.set $a2 (f32x4.add (local.get $a2) (f32x4.mul (local.get $v0) (v128.load offset=32 (local.get $r0)))))
            (local.set $a3 (f32x4.add (local.get $a3) (f32x4.mul (local.get $v0) (v128.load offset=48 (local.get $r0)))))
            (br_if $l1 (i32.lt_u (local.tee $k (i32.add (local.get $k) (i32.const 8))) (local.get $end)))))
        ;; Below 0: 0. (Not a number stays so, and -0 as it is.)
        (if (local.get $relu)
          (then
            (local.set $a0 (v128.andnot (local.get $a0) (f32x4.lt (local.get $a0) (local.get $z))))
            (local.set $a1 (v128.andnot (local.get $a1) (f32x4.lt (local.get $a1) (local.get $z))))
            (local.set $a2 (v128.andnot (local.get $a2) (f32x4.lt (local.get $a2) (local.get $z))))
            (local.set $a3 (v128.andnot (local.get $a3) (f32x4.lt (local.get $a3) (local.get $z))))))
        (v128.store (local.get $e) (local.get $a0))
        (v128.store offset=16 (local.get $e) (local.get $a1))
        (v128.store offset=32 (local.get $e) (local.get $a2))
        (v128.store offset=48 (local.get $e) (local.get $a3))
        (local.set $e (i32.add (local.get $e) (local.get $ostride)))
        (local.set $at (i32.add (local.get $at) (local.get $nstride)))
        (br_if $row (i32.lt_u (local.tee $r (i32.add (local.get $r) (i32.const 1)))
          (local.get $rows))))
      (local.set $w (i32.add (local.get $w) (local.get $pstride)))
      (local.set $b (i32.add (local.get $b) (i32.const 64)))
      (br_if $panel (i32.lt_u (local.tee $p (i32.add (local.get $p) (i32.const 64)))
        (local.get $ostride))))))
