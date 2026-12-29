// Run with Node 24 after barn_pack.py. Check the actual GPU decoder after
// piece cutting and instance reordering, including the world-space Z.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { parseProps } from "../../src/ui/views/LiveGame/court3d/gpu/props.ts";
import { courtsideSeats } from "../../src/ui/views/LiveGame/court3d/courtsideLayout.ts";
import { withEnds } from "../../src/ui/views/LiveGame/court3d/geometry.ts";
import { COLLEGE_BOWLS } from "../../src/ui/views/LiveGame/court3d/bowlData.ts";

const dir = process.argv[2] ?? "public/img/arena";
const deck = { ...COLLEGE_BOWLS.barn.floor, drop: 2 };
const rows = { endRows: 2, cornerRows: 2, nearRows: 2, deck };
const { seats } = withEnds(true, false, () => courtsideSeats(rows));
for (const name of ["courtside", "sideline", "extras"]) {
	const prefix = join(dir, "barn-" + name);
	const p = parseProps(Uint8Array.from(readFileSync(prefix + ".bin")).buffer);
	const png = readFileSync(prefix + "-light.png");
	assert.equal(png.readUInt32BE(16), p.lmSize);
	assert.equal(png.readUInt32BE(20), p.lmSize);
	assert.ok(!p.pair && p.pieces.n > 0);
	const copies = new DataView(p.copies.buffer, p.copies.byteOffset, p.copies.byteLength);
	const expected = new Set(seats.map(({ at, face }) => [
		Math.round(at.x / p.unit), Math.round(at.y / p.unit), Math.round(at.z / p.unit),
		face.x * 127, face.y * 127,
	].join(",")));
	let count = 0;
	for (const thing of p.things) {
		for (const lot of thing.lots) {
			assert.equal(lot.from, count);
			for (let i = 0; i < lot.many; i++) {
				const offset = 12 * count++;
				const xyz = [0, 2, 4].map(k => copies.getInt16(offset + k, true));
				if (name === "courtside") {
					const id = [...xyz, copies.getInt8(offset + 6), copies.getInt8(offset + 7)].join(",");
					assert.ok(expected.delete(id), id);
				} else if (name === "sideline") {
					assert.equal(xyz[2] * p.unit, -deck.drop);
				}
			}
		}
	}
	assert.equal(count * 12, p.copies.byteLength);
	assert.ok(count > 0);
	if (name === "courtside") assert.equal(expected.size, 0);
	console.log(name, p.pieces.n, "pieces,", count, "instances");
}
