;; THE NETS' ONE SUM (see nets.ts's lin): out = x W + b, relu'd or not, in
;; float32 four lanes at a time. Byte addresses into the one memory: W (nin
;; rows of nout), b, x, out, and room for nin indices. Only the rows of x
;; that are not 0, four at a time; each lane ((x0 w0 + x1 w1) + x2 w2) + x3 w3
;; then added to out - every step a float32 rounding, so nets.ts's plain
;; version (for a browser without these) comes to the same bits.
;; Assembled by wabt's wat2wasm (--enable-simd), into lin.wasm.ts.
(module
  (memory (export "mem") 1)
  (func (export "lin")
    (param $w i32) (param $b i32) (param $nin i32) (param $nout i32)
    (param $x i32) (param $out i32) (param $nz i32) (param $relu i32)
    (local $i i32) (local $k i32) (local $q i32) (local $j i32)
    (local $end4 i32) (local $stride i32) (local $p i32)
    (local $r0 i32) (local $r1 i32) (local $r2 i32) (local $r3 i32)
    (local $s0 f32) (local $s1 f32) (local $s2 f32) (local $s3 f32)
    (local $v0 v128) (local $v1 v128) (local $v2 v128) (local $v3 v128)
    (local $t v128) (local $f f32)
    ;; The rows of x not 0.
    (block $done
      (loop $scan
        (br_if $done (i32.ge_u (local.get $i) (local.get $nin)))
        (if (f32.ne (f32.load (i32.add (local.get $x) (i32.shl (local.get $i) (i32.const 2)))) (f32.const 0))
          (then
            (i32.store (i32.add (local.get $nz) (i32.shl (local.get $k) (i32.const 2))) (local.get $i))
            (local.set $k (i32.add (local.get $k) (i32.const 1)))))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $scan)))
    (local.set $stride (i32.shl (local.get $nout) (i32.const 2)))
    (local.set $end4 (i32.shl (i32.and (local.get $nout) (i32.const -4)) (i32.const 2)))
    (memory.copy (local.get $out) (local.get $b) (local.get $stride))
    ;; Four rows at a time.
    (block $d4
      (loop $l4
        (br_if $d4 (i32.gt_s (i32.add (local.get $q) (i32.const 4)) (local.get $k)))
        (local.set $p (i32.add (local.get $nz) (i32.shl (local.get $q) (i32.const 2))))
        (local.set $r0 (i32.load (local.get $p)))
        (local.set $r1 (i32.load offset=4 (local.get $p)))
        (local.set $r2 (i32.load offset=8 (local.get $p)))
        (local.set $r3 (i32.load offset=12 (local.get $p)))
        (local.set $s0 (f32.load (i32.add (local.get $x) (i32.shl (local.get $r0) (i32.const 2)))))
        (local.set $s1 (f32.load (i32.add (local.get $x) (i32.shl (local.get $r1) (i32.const 2)))))
        (local.set $s2 (f32.load (i32.add (local.get $x) (i32.shl (local.get $r2) (i32.const 2)))))
        (local.set $s3 (f32.load (i32.add (local.get $x) (i32.shl (local.get $r3) (i32.const 2)))))
        (local.set $r0 (i32.add (local.get $w) (i32.mul (local.get $r0) (local.get $stride))))
        (local.set $r1 (i32.add (local.get $w) (i32.mul (local.get $r1) (local.get $stride))))
        (local.set $r2 (i32.add (local.get $w) (i32.mul (local.get $r2) (local.get $stride))))
        (local.set $r3 (i32.add (local.get $w) (i32.mul (local.get $r3) (local.get $stride))))
        (local.set $v0 (f32x4.splat (local.get $s0)))
        (local.set $v1 (f32x4.splat (local.get $s1)))
        (local.set $v2 (f32x4.splat (local.get $s2)))
        (local.set $v3 (f32x4.splat (local.get $s3)))
        (local.set $j (i32.const 0))
        (block $dj
          (loop $lj
            (br_if $dj (i32.ge_u (local.get $j) (local.get $end4)))
            (local.set $t (f32x4.mul (local.get $v0) (v128.load (i32.add (local.get $r0) (local.get $j)))))
            (local.set $t (f32x4.add (local.get $t) (f32x4.mul (local.get $v1) (v128.load (i32.add (local.get $r1) (local.get $j))))))
            (local.set $t (f32x4.add (local.get $t) (f32x4.mul (local.get $v2) (v128.load (i32.add (local.get $r2) (local.get $j))))))
            (local.set $t (f32x4.add (local.get $t) (f32x4.mul (local.get $v3) (v128.load (i32.add (local.get $r3) (local.get $j))))))
            (v128.store (i32.add (local.get $out) (local.get $j))
              (f32x4.add (v128.load (i32.add (local.get $out) (local.get $j))) (local.get $t)))
            (local.set $j (i32.add (local.get $j) (i32.const 16)))
            (br $lj)))
        (block $dt
          (loop $lt
            (br_if $dt (i32.ge_u (local.get $j) (local.get $stride)))
            (local.set $f (f32.mul (local.get $s0) (f32.load (i32.add (local.get $r0) (local.get $j)))))
            (local.set $f (f32.add (local.get $f) (f32.mul (local.get $s1) (f32.load (i32.add (local.get $r1) (local.get $j))))))
            (local.set $f (f32.add (local.get $f) (f32.mul (local.get $s2) (f32.load (i32.add (local.get $r2) (local.get $j))))))
            (local.set $f (f32.add (local.get $f) (f32.mul (local.get $s3) (f32.load (i32.add (local.get $r3) (local.get $j))))))
            (f32.store (i32.add (local.get $out) (local.get $j))
              (f32.add (f32.load (i32.add (local.get $out) (local.get $j))) (local.get $f)))
            (local.set $j (i32.add (local.get $j) (i32.const 4)))
            (br $lt)))
        (local.set $q (i32.add (local.get $q) (i32.const 4)))
        (br $l4)))
    ;; The rest a row at a time.
    (block $d1
      (loop $l1
        (br_if $d1 (i32.ge_s (local.get $q) (local.get $k)))
        (local.set $r0 (i32.load (i32.add (local.get $nz) (i32.shl (local.get $q) (i32.const 2)))))
        (local.set $s0 (f32.load (i32.add (local.get $x) (i32.shl (local.get $r0) (i32.const 2)))))
        (local.set $r0 (i32.add (local.get $w) (i32.mul (local.get $r0) (local.get $stride))))
        (local.set $v0 (f32x4.splat (local.get $s0)))
        (local.set $j (i32.const 0))
        (block $dj1
          (loop $lj1
            (br_if $dj1 (i32.ge_u (local.get $j) (local.get $end4)))
            (v128.store (i32.add (local.get $out) (local.get $j))
              (f32x4.add (v128.load (i32.add (local.get $out) (local.get $j)))
                (f32x4.mul (local.get $v0) (v128.load (i32.add (local.get $r0) (local.get $j))))))
            (local.set $j (i32.add (local.get $j) (i32.const 16)))
            (br $lj1)))
        (block $dt1
          (loop $lt1
            (br_if $dt1 (i32.ge_u (local.get $j) (local.get $stride)))
            (f32.store (i32.add (local.get $out) (local.get $j))
              (f32.add (f32.load (i32.add (local.get $out) (local.get $j)))
                (f32.mul (local.get $s0) (f32.load (i32.add (local.get $r0) (local.get $j))))))
            (local.set $j (i32.add (local.get $j) (i32.const 4)))
            (br $lt1)))
        (local.set $q (i32.add (local.get $q) (i32.const 1)))
        (br $l1)))
    ;; Below 0: 0.
    (if (local.get $relu)
      (then
        (local.set $j (i32.const 0))
        (block $dr
          (loop $lr
            (br_if $dr (i32.ge_u (local.get $j) (local.get $stride)))
            (local.set $f (f32.load (i32.add (local.get $out) (local.get $j))))
            (if (f32.lt (local.get $f) (f32.const 0))
              (then (f32.store (i32.add (local.get $out) (local.get $j)) (f32.const 0))))
            (local.set $j (i32.add (local.get $j) (i32.const 4)))
            (br $lr)))))))
