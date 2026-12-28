;; WHICH WAY HE FACES, THE SUMS (see facing.ts, which has them written plainly:
;; the same sums in the same order, float64, so it comes to the same bits). Two
;; numbers go through side by side the whole way, the man himself and the same man
;; in a mirror; and eight rows of the weights at a time, each number of the first
;; of what they are counted for by, then the next (facing.ts's `eights`).
;; Assembled by wabt's wat2wasm (SIMD on), into facing.wasm.ts.
(module
  (memory (export "mem") 1)
  ;; $n pairs at $x by $groups eights of rows at $w, each eight's own number by
  ;; itself after them, into $out. $first: that one goes in before the others,
  ;; for him alone (what turns round in a mirror is summed in its place beside
  ;; him, then taken off him twice), and not after them for both.
  ;; $bends: bent after - x (27 + xx) / (27 + 9 xx), x no further out than 3.
  (func $layer (param $w i32) (param $x i32) (param $n i32) (param $out i32)
      (param $groups i32) (param $first i32) (param $bends i32)
    (local $at i32) (local $end i32) (local $own i32) (local $k i32) (local $h v128)
    (local $v0 v128) (local $v1 v128) (local $v2 v128) (local $v3 v128) (local $v4 v128) (local $v5 v128) (local $v6 v128) (local $v7 v128)
    (local.set $end (i32.add (local.get $x) (i32.shl (local.get $n) (i32.const 4))))
    (loop $eight
      (local.set $own (i32.add (local.get $w) (i32.shl (local.get $n) (i32.const 6))))
      (if (local.get $first)
        (then
          (local.set $v0 (v128.load64_zero offset=0 (local.get $own)))
          (local.set $v1 (v128.load64_zero offset=8 (local.get $own)))
          (local.set $v2 (v128.load64_zero offset=16 (local.get $own)))
          (local.set $v3 (v128.load64_zero offset=24 (local.get $own)))
          (local.set $v4 (v128.load64_zero offset=32 (local.get $own)))
          (local.set $v5 (v128.load64_zero offset=40 (local.get $own)))
          (local.set $v6 (v128.load64_zero offset=48 (local.get $own)))
          (local.set $v7 (v128.load64_zero offset=56 (local.get $own)))
        )
        (else
          (local.set $v0 (v128.const f64x2 0 0))
          (local.set $v1 (v128.const f64x2 0 0))
          (local.set $v2 (v128.const f64x2 0 0))
          (local.set $v3 (v128.const f64x2 0 0))
          (local.set $v4 (v128.const f64x2 0 0))
          (local.set $v5 (v128.const f64x2 0 0))
          (local.set $v6 (v128.const f64x2 0 0))
          (local.set $v7 (v128.const f64x2 0 0))
        ))
      (local.set $at (local.get $x))
      (loop $sum
        (local.set $h (v128.load (local.get $at)))
        (local.set $v0 (f64x2.add (local.get $v0) (f64x2.mul (v128.load64_splat offset=0 (local.get $w)) (local.get $h))))
        (local.set $v1 (f64x2.add (local.get $v1) (f64x2.mul (v128.load64_splat offset=8 (local.get $w)) (local.get $h))))
        (local.set $v2 (f64x2.add (local.get $v2) (f64x2.mul (v128.load64_splat offset=16 (local.get $w)) (local.get $h))))
        (local.set $v3 (f64x2.add (local.get $v3) (f64x2.mul (v128.load64_splat offset=24 (local.get $w)) (local.get $h))))
        (local.set $v4 (f64x2.add (local.get $v4) (f64x2.mul (v128.load64_splat offset=32 (local.get $w)) (local.get $h))))
        (local.set $v5 (f64x2.add (local.get $v5) (f64x2.mul (v128.load64_splat offset=40 (local.get $w)) (local.get $h))))
        (local.set $v6 (f64x2.add (local.get $v6) (f64x2.mul (v128.load64_splat offset=48 (local.get $w)) (local.get $h))))
        (local.set $v7 (f64x2.add (local.get $v7) (f64x2.mul (v128.load64_splat offset=56 (local.get $w)) (local.get $h))))
        (local.set $w (i32.add (local.get $w) (i32.const 64)))
        (local.set $at (i32.add (local.get $at) (i32.const 16)))
        (br_if $sum (i32.lt_u (local.get $at) (local.get $end))))
      (if (local.get $first)
        (then
          (local.set $v0 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v0) (local.get $v0))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v0))))
          (local.set $v1 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v1) (local.get $v1))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v1))))
          (local.set $v2 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v2) (local.get $v2))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v2))))
          (local.set $v3 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v3) (local.get $v3))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v3))))
          (local.set $v4 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v4) (local.get $v4))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v4))))
          (local.set $v5 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v5) (local.get $v5))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v5))))
          (local.set $v6 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v6) (local.get $v6))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v6))))
          (local.set $v7 (f64x2.sub
            (i8x16.shuffle 0 1 2 3 4 5 6 7 0 1 2 3 4 5 6 7 (local.get $v7) (local.get $v7))
            (f64x2.mul (v128.const f64x2 0 2) (local.get $v7))))
        )
        (else
          (local.set $v0 (f64x2.add (local.get $v0) (v128.load64_splat offset=0 (local.get $own))))
          (local.set $v1 (f64x2.add (local.get $v1) (v128.load64_splat offset=8 (local.get $own))))
          (local.set $v2 (f64x2.add (local.get $v2) (v128.load64_splat offset=16 (local.get $own))))
          (local.set $v3 (f64x2.add (local.get $v3) (v128.load64_splat offset=24 (local.get $own))))
          (local.set $v4 (f64x2.add (local.get $v4) (v128.load64_splat offset=32 (local.get $own))))
          (local.set $v5 (f64x2.add (local.get $v5) (v128.load64_splat offset=40 (local.get $own))))
          (local.set $v6 (f64x2.add (local.get $v6) (v128.load64_splat offset=48 (local.get $own))))
          (local.set $v7 (f64x2.add (local.get $v7) (v128.load64_splat offset=56 (local.get $own))))
        ))
      (v128.store offset=0 (local.get $out) (local.get $v0))
      (v128.store offset=16 (local.get $out) (local.get $v1))
      (v128.store offset=32 (local.get $out) (local.get $v2))
      (v128.store offset=48 (local.get $out) (local.get $v3))
      (v128.store offset=64 (local.get $out) (local.get $v4))
      (v128.store offset=80 (local.get $out) (local.get $v5))
      (v128.store offset=96 (local.get $out) (local.get $v6))
      (v128.store offset=112 (local.get $out) (local.get $v7))
      (if (local.get $bends)
        (then
          (local.set $k (i32.const 8))
          (loop $bend
            (local.set $h (f64x2.pmax
              (f64x2.pmin (v128.load (local.get $out)) (v128.const f64x2 3 3))
              (v128.const f64x2 -3 -3)))
            (local.set $v0 (f64x2.mul (local.get $h) (local.get $h)))
            (v128.store (local.get $out) (f64x2.div
              (f64x2.mul (local.get $h) (f64x2.add (v128.const f64x2 27 27) (local.get $v0)))
              (f64x2.add (v128.const f64x2 27 27) (f64x2.mul (v128.const f64x2 9 9) (local.get $v0)))))
            (local.set $out (i32.add (local.get $out) (i32.const 16)))
            (br_if $bend (local.tee $k (i32.sub (local.get $k) (i32.const 1))))))
        (else (local.set $out (i32.add (local.get $out) (i32.const 128)))))
      (local.set $w (i32.add (local.get $w) (i32.const 64)))
      (br_if $eight (local.tee $groups (i32.sub (local.get $groups) (i32.const 1))))))
  ;; What he sees ($ins pairs at 0) through all three: $wide between them (a whole
  ;; number of eights), the last ones eight, at 1536. The weights from 2048 on.
  (func (export "through") (param $ins i32) (param $wide i32) (param $b i32) (param $c i32)
    (local $eights i32)
    (local.set $eights (i32.shr_u (local.get $wide) (i32.const 3)))
    (call $layer (i32.const 2048) (i32.const 0) (local.get $ins) (i32.const 512) (local.get $eights) (i32.const 1) (i32.const 1))
    (call $layer (local.get $b) (i32.const 512) (local.get $wide) (i32.const 1024) (local.get $eights) (i32.const 0) (i32.const 1))
    (call $layer (local.get $c) (i32.const 1024) (local.get $wide) (i32.const 1536) (i32.const 1) (i32.const 0) (i32.const 0))))
