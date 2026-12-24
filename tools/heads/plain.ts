// THE HEAD THAT STANDS IN FOR A MAN'S OWN TILL IT IS MADE (public/img/heads/
// plain.bin - see court3d/plainHead.ts): a usual one, with short hair and with
// none, made as the game makes a head seen small - three times over in other
// colors, and so how much of each of its pixels is his skin's color, how much
// his hair's, and what is its own.
// usage: node tools/heads/plain.ts
// (Then PLAIN_URL's v in plainHead.ts.)
import fs from "node:fs";
import { gzipSync } from "node:zlib";
import {
	CAST,
	CAST_POINTS,
} from "../../src/ui/views/LiveGame/court3d/castLook.ts";
import { headOf } from "../../src/ui/views/LiveGame/court3d/headMake.ts";
import {
	PLAIN_CELL,
	PLAIN_MAGIC,
	PLAIN_ONE,
} from "../../src/ui/views/LiveGame/court3d/plainHead.ts";
import { FACE, PUBLIC } from "./usual.ts";

const hex = (n: number) => `#${n.toString(16).padStart(2, "0").repeat(3)}`;
const SKIN = [150, 180] as const;
const HAIR = [60, 90] as const;
const castOf = async (id: string, skin: number, hair: number) =>
	(await headOf({
		face: {
			...FACE,
			body: { ...FACE.body, color: hex(skin) },
			hair: { ...FACE.hair, id, color: hex(hair) },
		},
		colors: undefined,
		capOn: false,
		bare: false,
		grow: true,
		beards: true,
		drawn: true,
		sculpt: false,
		small: true,
		castOnly: true,
	}))!.cast!;

const head = Buffer.alloc(4);
head.writeUInt32LE(PLAIN_MAGIC);
const parts = [head];
const byte = (v: number) => Math.round(Math.min(255, Math.max(0, v)));
for (const id of ["short", "bald"]) {
	const at = await castOf(id, SKIN[0], HAIR[0]);
	const skin = await castOf(id, SKIN[1], HAIR[0]);
	const hair = await castOf(id, SKIN[0], HAIR[1]);
	const n = CAST.pic.w * CAST.pic.h;
	const px = Buffer.alloc(n * PLAIN_CELL);
	for (let p = 0; p < n; p++) {
		const share = (of: Uint8Array, by: number) =>
			[0, 1, 2].reduce((a, k) => a + of[p * 4 + k]! - at.pic[p * 4 + k]!, 0) /
			3 /
			by;
		const s = byte(share(skin.pic, SKIN[1] - SKIN[0]) * PLAIN_ONE);
		const h = byte(share(hair.pic, HAIR[1] - HAIR[0]) * PLAIN_ONE);
		const o = p * PLAIN_CELL;
		px[o] = s;
		px[o + 1] = h;
		for (let k = 0; k < 3; k++) {
			px[o + 2 + k] = byte(
				at.pic[p * 4 + k]! - (s * SKIN[0] + h * HAIR[0]) / PLAIN_ONE,
			);
		}
		px[o + 5] = at.pic[p * 4 + 3]!;
	}
	const reach = Buffer.alloc(4);
	reach.writeFloatLE(at.reach);
	parts.push(
		reach,
		Buffer.from(at.points.buffer, at.points.byteOffset, CAST_POINTS * 8),
		px,
	);
}
const all = Buffer.concat(parts);
fs.writeFileSync(`${PUBLIC}/img/heads/plain.bin`, all);
console.log("plain.bin", all.length, "gzipped", gzipSync(all).length);
