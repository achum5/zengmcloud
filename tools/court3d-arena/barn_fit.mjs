import { courtsideSeats, courtsideProps } from "../../src/ui/views/LiveGame/court3d/courtsideLayout.ts";
import { withEnds } from "../../src/ui/views/LiveGame/court3d/geometry.ts";
import { COLLEGE_BOWLS } from "../../src/ui/views/LiveGame/court3d/bowlData.ts";
// Run with Node 24 and the BARN_DECK_CHECK export, not the live file.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { parseBowl } from "../../src/ui/views/LiveGame/court3d/bowlData.ts";
import {
	BENCH_SEATS, TABLE_D, TABLE_H, TABLE_Y, seatSpot, standSpot,
} from "../../src/ui/views/LiveGame/court3d/geometry.ts";

const b = parseBowl(Uint8Array.from(readFileSync(process.argv[2])).buffer);
const floor = [];
for (let i = 0; i < b.index.length; i += 3) {
	const tri = Array.from(b.index.slice(i, i + 3), k =>
		Array.from(b.pos.slice(3*k, 3*k+3), n => n*b.unit),
	);
	if (tri.every(p => p[2] === -2)) {
		floor.push(tri);
	}
}
assert.ok(floor.length, "Expected the lowered perimeter in the baked bowl");
const edge = (a, b, x, y) => (b[0]-a[0])*(y-a[1]) - (b[1]-a[1])*(x-a[0]);
const below = ({x, y}) => floor.some(([a,b,c]) => {
	const sides = [edge(a,b,x,y), edge(b,c,x,y), edge(c,a,x,y)];
	return sides.every(n => n >= 0) || sides.every(n => n <= 0);
});
const seats = [0, 1].flatMap(t =>
	Array.from({length: BENCH_SEATS}, (_, i) => seatSpot(t, i)),
);
// Only include the far sideline triangles crossing midcourt. The end
// returns also have negative y coordinates, but do not border the table.
const far = floor.filter(tri =>
	tri.every(p => p[1] < 0) && tri.some(p => p[0] < 47) && tri.some(p => p[0] > 47),
);
assert.ok(far.length);
const lip = Math.max(...far.flat().map(p => p[1]));
console.log({
	lip, seatsBelow: seats.filter(below).length,
	standingBelow: seats.map(standSpot).filter(below).length,
	tableFront: TABLE_Y, tableBack: TABLE_Y-TABLE_D,
	minimumTableShift: Math.max(0, TABLE_Y-lip),
	tableHeightAboveWoodIfLowered: TABLE_H-2,
});
assert.equal(seats.filter(below).length, seats.length, "Seat center on wood");
assert.ok(!below({x: 47, y: 25}), "Lower floor extends through midcourt");

if (process.argv[3]) {
	// propfile.py v2, first instance group is the two team benches.
	const file = readFileSync(process.argv[3]);
	assert.equal(file.toString("ascii", 0, 4), "PROP");
	assert.equal(file.readUInt32LE(4), 2);
	const unit = file.readFloatLE(20);
	const table = 48 + 20 * file.readUInt32LE(8) +
		4 * Math.ceil(file.readUInt32LE(44) * file.readUInt32LE(28) / 4);
	assert.equal(file.readUInt32LE(table + 8), seats.length);
	const start = table + 12 * file.readUInt32LE(40);
	const chairs = seats.map((_, i) => {
		const offset = start + 12 * i;
		assert.equal(file.readInt16LE(offset + 4), 0);
		return {x: file.readInt16LE(offset) * unit, y: file.readInt16LE(offset + 2) * unit};
	});
	const byX = (a, b) => a.x - b.x;
	seats.sort(byX);
	chairs.sort(byX);
	for (const [i, chair] of chairs.entries()) {
		assert.ok(Math.abs(chair.x - seats[i].x) <= unit / 2);
		// Keep the existing hip offset (BENCH_Y + .9 vs chair at +1).
		const hip = {x: seats[i].x, y: chair.y - 0.1};
		assert.ok(below(hip) && below(standSpot(hip)), "Bench crosses deck");
	}
	console.log("Aligned seated and standing centers below deck", chairs.length);
}

if (process.argv[4]) {
	const file = readFileSync(process.argv[4]);
	assert.equal(file.toString("ascii", 0, 4), "PROP");
	assert.equal(file.readUInt32LE(4), 2);
	const unit = file.readFloatLE(20);
	const table = 48 + 20 * file.readUInt32LE(8) +
		4 * Math.ceil(file.readUInt32LE(44) * file.readUInt32LE(28) / 4);
	const start = table + 12 * file.readUInt32LE(40);
	const deck = { ...COLLEGE_BOWLS.barn.floor, drop: -floor[0][0][2] };
	assert.equal(deck.side, -lip);
	const rows = { endRows: 2, cornerRows: 2, nearRows: 2 };
	const { seats: places, steps } = withEnds(true, false, () => courtsideSeats({...rows, deck}));
	assert.equal(places.length, file.readUInt32LE(table + 8));
	// Blender brings a representative chair to the front of the list.
	const key = (at, face) => [Math.round(at.x/unit), Math.round(at.y/unit),
		Math.round((at.z + deck.drop)/unit), face.x*127, face.y*127].join(",");
	const pending = new Set(places.map(({at, face}) => key(at, face)));
	assert.equal(pending.size, places.length);
	for (let i = 0; i < places.length; i++) {
		const p = start + 12*i;
		const id = [file.readInt16LE(p), file.readInt16LE(p+2), file.readInt16LE(p+4),
			file.readInt8(p+6), file.readInt8(p+7)].join(",");
		assert.ok(pending.delete(id), "Unmatched courtside chair " + id);
	}
	assert.equal(steps.filter(s => s.z === 0).length, 2);
	for (const s of steps) {
		assert.equal(s.base, -deck.drop);
		assert.ok(s.z > s.base && s.z <= 0);
	}
	const under = (at, s) => at.x >= s.x0 && at.x <= s.x1 &&
		at.y >= s.y0 && at.y <= s.y1;
	for (const {at} of [...places, ...courtsideProps({...rows, deck})]) {
		assert.ok(below(at));
		const bearing = steps.filter(s => under(at, s));
		assert.ok(bearing.length <= 1);
		assert.equal(at.z, bearing[0]?.z ?? -deck.drop);
	}
	const props = courtsideProps({...rows, deck});
	assert.equal(props.length, 6);
	assert.ok(props.every(({at}) => below(at)));
	console.log("Matched courtside chairs and facings", places.length);
}
