;; THE NETS' ONE SUM (see nets.ts's lin): out = x W + b, relu'd or not, in
;; float32 four lanes at a time, for `rows` rows of x at once (each row of
;; x to its row of out). Byte addresses into the one memory: W (nin rows of
;; nout), b, x (rows of nin), out (rows of nout), and room for each row's
;; count and indices (rows of nin + 1). Only the rows of W where x is not 0,
;; four at a time; each lane ((x0 w0 + x1 w1) + x2 w2) + x3 w3 then added to
;; out - every step a float32 rounding, so nets.ts's plain version (for a
;; browser without these) comes to the same bits. Written out 32 numbers of
;; a row of W to a turn of the loop: four to a turn, a third of the time
;; went on the turns themselves.
;;
;; The rows one after another in the one call: W read from memory for the
;; first and from the cache for the rest, not fetched afresh after whatever
;; ran between one man's call and the next's.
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
    (local $i i32)
    (block $done
      (loop $l
        (br_if $done (i32.ge_u (local.get $i) (local.get $n)))
        (v128.store (i32.add (local.get $to) (local.get $i))
          (call $get (i32.add (local.get $from) (local.get $i))))
        (local.set $i (i32.add (local.get $i) (i32.const 16)))
        (br $l))))
  (func $give (param $to i32) (param $from i32) (param $n i32)
    (local $i i32)
    (block $done
      (loop $l
        (br_if $done (i32.ge_u (local.get $i) (local.get $n)))
        (call $put (i32.add (local.get $to) (local.get $i))
          (v128.load (i32.add (local.get $from) (local.get $i))))
        (local.set $i (i32.add (local.get $i) (i32.const 16)))
        (br $l))))
  ;; The sum, x from the room (at $rx) and out to it (at $ro).
  (func (export "lin")
    (param $w i32) (param $b i32) (param $nin i32) (param $nout i32)
    (param $x i32) (param $out i32) (param $nz i32) (param $relu i32)
    (param $rows i32) (param $rx i32) (param $ro i32)
    (call $take (local.get $x) (local.get $rx)
      (i32.shl (i32.mul (local.get $nin) (local.get $rows)) (i32.const 2)))
    (call $sum (local.get $w) (local.get $b) (local.get $nin) (local.get $nout)
      (local.get $x) (local.get $out) (local.get $nz) (local.get $relu)
      (local.get $rows))
    (call $give (local.get $ro) (local.get $out)
      (i32.shl (i32.mul (local.get $nout) (local.get $rows)) (i32.const 2))))
  (func $sum
    (param $w i32) (param $b i32) (param $nin i32) (param $nout i32)
    (param $x i32) (param $out i32) (param $nz i32) (param $relu i32)
    (param $rows i32)
    (local $i i32) (local $k i32) (local $q i32) (local $j i32)
    (local $end4 i32) (local $stride i32) (local $p i32)
    (local $r0 i32) (local $r1 i32) (local $r2 i32) (local $r3 i32)
    (local $s0 f32) (local $s1 f32) (local $s2 f32) (local $s3 f32)
    (local $a0 i32) (local $a1 i32) (local $a2 i32) (local $a3 i32) (local $ao i32) (local $endu i32)
    (local $v0 v128) (local $v1 v128) (local $v2 v128) (local $v3 v128)
    (local $t v128) (local $f f32)
    (local $r i32) (local $xr i32) (local $or i32) (local $nr i32)
    (local $xstride i32) (local $nstride i32)
    (local.set $stride (i32.shl (local.get $nout) (i32.const 2)))
    (local.set $xstride (i32.shl (local.get $nin) (i32.const 2)))
    (local.set $nstride (i32.add (local.get $xstride) (i32.const 4)))
    (local.set $end4 (i32.shl (i32.and (local.get $nout) (i32.const -4)) (i32.const 2)))
    ;; (As far as whole turns of 32 go, in bytes - and of 4, above.)
    (local.set $endu (i32.shl (i32.and (local.get $nout) (i32.const -32)) (i32.const 2)))
    ;; Each row's rows of W not 0: its count, then them.
    (block $dscan
      (loop $lscan
        (br_if $dscan (i32.ge_u (local.get $r) (local.get $rows)))
        (local.set $xr (i32.add (local.get $x) (i32.mul (local.get $r) (local.get $xstride))))
        (local.set $nr (i32.add (local.get $nz) (i32.mul (local.get $r) (local.get $nstride))))
        (local.set $i (i32.const 0))
        (local.set $k (i32.const 0))
        (block $done
          (loop $scan
            (br_if $done (i32.ge_u (local.get $i) (local.get $nin)))
            (if (f32.ne (f32.load (i32.add (local.get $xr) (i32.shl (local.get $i) (i32.const 2)))) (f32.const 0))
              (then
                (i32.store offset=4 (i32.add (local.get $nr) (i32.shl (local.get $k) (i32.const 2))) (local.get $i))
                (local.set $k (i32.add (local.get $k) (i32.const 1)))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $scan)))
        (i32.store (local.get $nr) (local.get $k))
        (local.set $r (i32.add (local.get $r) (i32.const 1)))
        (br $lscan)))
    ;; Each row's sums.
    (local.set $r (i32.const 0))
    (block $drow
      (loop $lrow
        (br_if $drow (i32.ge_u (local.get $r) (local.get $rows)))
        (local.set $xr (i32.add (local.get $x) (i32.mul (local.get $r) (local.get $xstride))))
        (local.set $or (i32.add (local.get $out) (i32.mul (local.get $r) (local.get $stride))))
        (local.set $nr (i32.add (local.get $nz) (i32.mul (local.get $r) (local.get $nstride))))
        (local.set $k (i32.load (local.get $nr)))
        (memory.copy (local.get $or) (local.get $b) (local.get $stride))
        (local.set $q (i32.const 0))
        ;; Four rows of W at a time.
        (block $d4
          (loop $l4
            (br_if $d4 (i32.gt_s (i32.add (local.get $q) (i32.const 4)) (local.get $k)))
            (local.set $p (i32.add (local.get $nr) (i32.shl (local.get $q) (i32.const 2))))
            (local.set $r0 (i32.load offset=4 (local.get $p)))
            (local.set $r1 (i32.load offset=8 (local.get $p)))
            (local.set $r2 (i32.load offset=12 (local.get $p)))
            (local.set $r3 (i32.load offset=16 (local.get $p)))
            (local.set $s0 (f32.load (i32.add (local.get $xr) (i32.shl (local.get $r0) (i32.const 2)))))
            (local.set $s1 (f32.load (i32.add (local.get $xr) (i32.shl (local.get $r1) (i32.const 2)))))
            (local.set $s2 (f32.load (i32.add (local.get $xr) (i32.shl (local.get $r2) (i32.const 2)))))
            (local.set $s3 (f32.load (i32.add (local.get $xr) (i32.shl (local.get $r3) (i32.const 2)))))
            (local.set $r0 (i32.add (local.get $w) (i32.mul (local.get $r0) (local.get $stride))))
            (local.set $r1 (i32.add (local.get $w) (i32.mul (local.get $r1) (local.get $stride))))
            (local.set $r2 (i32.add (local.get $w) (i32.mul (local.get $r2) (local.get $stride))))
            (local.set $r3 (i32.add (local.get $w) (i32.mul (local.get $r3) (local.get $stride))))
            (local.set $v0 (f32x4.splat (local.get $s0)))
            (local.set $v1 (f32x4.splat (local.get $s1)))
            (local.set $v2 (f32x4.splat (local.get $s2)))
            (local.set $v3 (f32x4.splat (local.get $s3)))
            (local.set $j (i32.const 0))
            (block $dju
              (loop $lju
                (br_if $dju (i32.ge_u (local.get $j) (local.get $endu)))
                (local.set $a0 (i32.add (local.get $r0) (local.get $j)))
                (local.set $a1 (i32.add (local.get $r1) (local.get $j)))
                (local.set $a2 (i32.add (local.get $r2) (local.get $j)))
                (local.set $a3 (i32.add (local.get $r3) (local.get $j)))
                (local.set $ao (i32.add (local.get $or) (local.get $j)))
                (v128.store (local.get $ao)
                  (f32x4.add (v128.load (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load (local.get $a3))))))
                (v128.store offset=16 (local.get $ao)
                  (f32x4.add (v128.load offset=16 (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load offset=16 (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load offset=16 (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load offset=16 (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load offset=16 (local.get $a3))))))
                (v128.store offset=32 (local.get $ao)
                  (f32x4.add (v128.load offset=32 (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load offset=32 (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load offset=32 (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load offset=32 (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load offset=32 (local.get $a3))))))
                (v128.store offset=48 (local.get $ao)
                  (f32x4.add (v128.load offset=48 (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load offset=48 (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load offset=48 (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load offset=48 (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load offset=48 (local.get $a3))))))
                (v128.store offset=64 (local.get $ao)
                  (f32x4.add (v128.load offset=64 (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load offset=64 (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load offset=64 (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load offset=64 (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load offset=64 (local.get $a3))))))
                (v128.store offset=80 (local.get $ao)
                  (f32x4.add (v128.load offset=80 (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load offset=80 (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load offset=80 (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load offset=80 (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load offset=80 (local.get $a3))))))
                (v128.store offset=96 (local.get $ao)
                  (f32x4.add (v128.load offset=96 (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load offset=96 (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load offset=96 (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load offset=96 (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load offset=96 (local.get $a3))))))
                (v128.store offset=112 (local.get $ao)
                  (f32x4.add (v128.load offset=112 (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load offset=112 (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load offset=112 (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load offset=112 (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load offset=112 (local.get $a3))))))
                (local.set $j (i32.add (local.get $j) (i32.const 128)))
                (br $lju)))
            (block $dj
              (loop $lj
                (br_if $dj (i32.ge_u (local.get $j) (local.get $end4)))
                (local.set $a0 (i32.add (local.get $r0) (local.get $j)))
                (local.set $a1 (i32.add (local.get $r1) (local.get $j)))
                (local.set $a2 (i32.add (local.get $r2) (local.get $j)))
                (local.set $a3 (i32.add (local.get $r3) (local.get $j)))
                (local.set $ao (i32.add (local.get $or) (local.get $j)))
                (v128.store (local.get $ao)
                  (f32x4.add (v128.load (local.get $ao))
                    (f32x4.add (f32x4.add (f32x4.add
                      (f32x4.mul (local.get $v0) (v128.load (local.get $a0)))
                      (f32x4.mul (local.get $v1) (v128.load (local.get $a1))))
                      (f32x4.mul (local.get $v2) (v128.load (local.get $a2))))
                      (f32x4.mul (local.get $v3) (v128.load (local.get $a3))))))
                (local.set $j (i32.add (local.get $j) (i32.const 16)))
                (br $lj)))
            (block $dt
              (loop $lt
                (br_if $dt (i32.ge_u (local.get $j) (local.get $stride)))
                (local.set $f (f32.mul (local.get $s0) (f32.load (i32.add (local.get $r0) (local.get $j)))))
                (local.set $f (f32.add (local.get $f) (f32.mul (local.get $s1) (f32.load (i32.add (local.get $r1) (local.get $j))))))
                (local.set $f (f32.add (local.get $f) (f32.mul (local.get $s2) (f32.load (i32.add (local.get $r2) (local.get $j))))))
                (local.set $f (f32.add (local.get $f) (f32.mul (local.get $s3) (f32.load (i32.add (local.get $r3) (local.get $j))))))
                (f32.store (i32.add (local.get $or) (local.get $j))
                  (f32.add (f32.load (i32.add (local.get $or) (local.get $j))) (local.get $f)))
                (local.set $j (i32.add (local.get $j) (i32.const 4)))
                (br $lt)))
            (local.set $q (i32.add (local.get $q) (i32.const 4)))
            (br $l4)))
        ;; The rest a row of W at a time.
        (block $d1
          (loop $l1
            (br_if $d1 (i32.ge_s (local.get $q) (local.get $k)))
            (local.set $r0 (i32.load offset=4 (i32.add (local.get $nr) (i32.shl (local.get $q) (i32.const 2)))))
            (local.set $s0 (f32.load (i32.add (local.get $xr) (i32.shl (local.get $r0) (i32.const 2)))))
            (local.set $r0 (i32.add (local.get $w) (i32.mul (local.get $r0) (local.get $stride))))
            (local.set $v0 (f32x4.splat (local.get $s0)))
            (local.set $j (i32.const 0))
            (block $dj1
              (loop $lj1
                (br_if $dj1 (i32.ge_u (local.get $j) (local.get $end4)))
                (v128.store (i32.add (local.get $or) (local.get $j))
                  (f32x4.add (v128.load (i32.add (local.get $or) (local.get $j)))
                    (f32x4.mul (local.get $v0) (v128.load (i32.add (local.get $r0) (local.get $j))))))
                (local.set $j (i32.add (local.get $j) (i32.const 16)))
                (br $lj1)))
            (block $dt1
              (loop $lt1
                (br_if $dt1 (i32.ge_u (local.get $j) (local.get $stride)))
                (f32.store (i32.add (local.get $or) (local.get $j))
                  (f32.add (f32.load (i32.add (local.get $or) (local.get $j)))
                    (f32.mul (local.get $s0) (f32.load (i32.add (local.get $r0) (local.get $j))))))
                (local.set $j (i32.add (local.get $j) (i32.const 4)))
                (br $lt1)))
            (local.set $q (i32.add (local.get $q) (i32.const 1)))
            (br $l1)))
        ;; Below 0: 0. (Not a number stays so, and -0 as it is.)
        (if (local.get $relu)
          (then
            (local.set $j (i32.const 0))
            (block $dr4
              (loop $lr4
                (br_if $dr4 (i32.ge_u (local.get $j) (local.get $end4)))
                (local.set $a0 (i32.add (local.get $or) (local.get $j)))
                (local.set $t (v128.load (local.get $a0)))
                (v128.store (local.get $a0)
                  (v128.andnot (local.get $t)
                    (f32x4.lt (local.get $t) (v128.const f32x4 0 0 0 0))))
                (local.set $j (i32.add (local.get $j) (i32.const 16)))
                (br $lr4)))
            (block $dr
              (loop $lr
                (br_if $dr (i32.ge_u (local.get $j) (local.get $stride)))
                (local.set $f (f32.load (i32.add (local.get $or) (local.get $j))))
                (if (f32.lt (local.get $f) (f32.const 0))
                  (then (f32.store (i32.add (local.get $or) (local.get $j)) (f32.const 0))))
                (local.set $j (i32.add (local.get $j) (i32.const 4)))
                (br $lr)))))
        (local.set $r (i32.add (local.get $r) (i32.const 1)))
        (br $lrow)))))
