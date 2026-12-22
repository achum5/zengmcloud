import { makeCourtRng } from "../courtRng.ts";
import type { Bowl } from "./bowlData.ts";
import { FAN_MODELS } from "./bowlFanModels.ts";
import type { FanLook, SeatedCrowd } from "./bowlFans.ts";
import { type Person, SEAT, whoOf } from "./courtsidePeople.ts";
import { NEXT_UP, rowFinder } from "./nearRows.ts";

// WHO IS IN THE NEAR SIDE'S FRONT ROWS (see nearRows.ts): the crowd's own, each as one of the people made in Blender
// for the seats on the floor - all of him, from any side.
const HIS_CELL = 100_000;
const KID = 0.86;
export const nearRowPeople = (
	bowl: Bowl,
	looks: readonly FanLook[],
	crowd: SeatedCrowd,
	seed: string,
): Person[] => {
	const rng = makeCourtRng(`near rows|${seed}`);
	const { unit: u, seat } = bowl;
	const rowOf = rowFinder(bowl.rows, bowl.anchors);
	const out: Person[] = [];
	for (let s = bowl.seats - bowl.near.seats; s < bowl.seats; s++) {
		const x = seat[s * 4]! * u;
		const y = seat[s * 4 + 1]! * u;
		const z = seat[s * 4 + 2]! * u;
		const row = rowOf(x, y);
		// (Not somebody on another deck, over them.)
		if (row >= bowl.rows.length || Math.abs(z - bowl.rows[row]!.z) > NEXT_UP) {
			continue;
		}
		const l = looks[crowd.seat[s * 4]!]!;
		const m = FAN_MODELS[l.model];
		const who = whoOf(
			{
				female: m?.hair === "long" || m?.hair === "bun",
				skin: l.fan.skin,
				outfit:
					l.fan.number !== undefined
						? "jersey"
						: m?.outfit === "suit"
							? "suit"
							: l.fan.jacket
								? "jacket"
								: "shirt",
				color: l.fan.jacket ?? l.color,
				team: [l.color, l.trim],
				hair: l.hair,
				shoes: l.shoes,
				cap: !!l.fan.cap,
				phone: l.phone,
				towel: !!l.towel,
			},
			rng,
		);
		if (l.kid) {
			who.size *= KID;
		}
		const a = (seat[s * 4 + 3]! / 32767) * Math.PI;
		const rise = crowd.seat[s * 4 + 2]! / 65535;
		out.push({
			// (His feet down from the seat he is in, as he was made to sit.)
			at: { x, y, z: z - SEAT * who.size },
			face: { x: Math.cos(a), y: Math.sin(a) },
			who,
			cell: HIS_CELL + s,
			home: l.homeFan,
			rise,
			row,
			want: crowd.seat[s * 4 + 1]!,
		});
	}
	return out;
};
