;; THE ROOM lin.wat's x and out go through (see there): the one memory of the
;; two a script opens, 64 KB of each, and how lin.wat gets at it.
;; Assembled by wabt's wat2wasm (SIMD on), into lin.wasm.ts.
(module
  (memory (export "mem") 2)
  (func (export "get") (param $at i32) (result v128)
    (v128.load (local.get $at)))
  (func (export "put") (param $at i32) (param $v v128)
    (v128.store (local.get $at) (local.get $v))))
