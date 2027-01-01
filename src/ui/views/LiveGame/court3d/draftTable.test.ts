import { assert, describe, test } from "vitest";
import { faceFor } from "./crewWho.ts";
import { stageOnTheClock } from "./draftClock.ts";
import { GUEST_PID, withGuests } from "./draftGuests.ts";
import { realFace, type Kid, type RealKin } from "./draftKin.ts";
import {
	BROTHER,
	FATHER,
	MOTHER,
	kinAt,
	placesOf,
	stageDraftNight,
	takeOf,
	type DraftKin,
	type DraftTake,
} from "./draftStage.ts";

// HIS FAMILY WHO ARE IN THE GAME THEMSELVES, AT HIS TABLE (see draftStage.ts
// kinAt): his father and his brothers, alive, each as himself.

const man = (pid: number, who: RealKin["who"], age: number): RealKin => ({
	who,
	pid,
	face: {
		...faceFor(`real|${pid}`, false),
		accessories: { id: "headband" },
		hair: { id: "afro", color: "#272421", flip: false },
	},
	hgt: 70 + (pid % 15),
	weight: 190 + (pid % 60),
	age,
});
const DAD = man(9001, "dad", 51);
const BRO = man(9002, "brother", 24);
const BRO2 = man(9003, "brother", 21);
const FAMILIES: ["mom" | "dad", DraftKin][] = [
	["mom", "dad"],
	["mom", "brother"],
	["mom", "none"],
	["dad", "mom"],
	["dad", "none"],
];
const takes = (): DraftTake[] =>
	FAMILIES.map(([hugger, other], i) => ({ ...takeOf(i), hugger, other }));
const night = (pid: number, kid: Kid, take: DraftTake) => {
	const s = stageDraftNight(pid, kid, take);
	return withGuests(s, { seed: "2026", focus: s.focus, heedFrom: s.heedFrom });
};
const is = (m: { face: { hair: { id: string } }; hgt: number }, r: RealKin) =>
	m.face.hair.id === r.face.hair.id && m.hgt === r.hgt;

describe("his family who are in the game themselves, at his table", () => {
	test("nobody of his in it: his table as it always was", () => {
		for (const take of takes()) {
			const t = kinAt(take, { hgt: 80 });
			assert.strictEqual(t.take, take);
			assert.isUndefined(t.hugger);
			assert.isUndefined(t.other);
			assert.deepEqual(t.guests, []);
		}
	});

	test("his father: at it as himself whoever else is - hugging him first, or after his mother", () => {
		for (const [i, take] of takes().entries()) {
			const s = night(50 + i, { hgt: 80, real: [DAD] }, take);
			const dad = s.cast!.filter((m) => m.pid === FATHER);
			assert.strictEqual(dad.length, 1, `${take.hugger}+${take.other}`);
			assert.isTrue(is(dad[0]!, DAD));
			assert.strictEqual(dad[0]!.weight, DAD.weight);
			// (Nothing on his head he played in.)
			assert.strictEqual(dad[0]!.face.accessories.id, "none");
			// His mother still the first to him, if she was.
			assert.strictEqual(s.take.hugger, take.hugger);
			if (take.hugger === "mom") {
				assert.strictEqual(s.take.other, "dad");
				assert.strictEqual(s.cast!.filter((m) => m.pid === MOTHER).length, 1);
			} else {
				assert.strictEqual(s.take.other, take.other);
			}
			// And up on his feet with the rest of them the whole way.
			for (const t of [0, s.night.call + 1500, s.ms]) {
				assert.isDefined(s.castAt!(t).find((c) => c.pid === FATHER));
			}
			assert.isAtMost(s.ms, 40_000);
		}
	});

	test("his father known to have died: nobody in his place", () => {
		for (const [i, take] of takes().entries()) {
			const s = night(70 + i, { hgt: 80, noDad: true }, take);
			assert.isUndefined(s.cast!.find((m) => m.pid === FATHER));
			assert.strictEqual(s.take.hugger, "mom");
			assert.notStrictEqual(s.take.other, "dad");
			assert.isUndefined(s.castAt!(5000).find((c) => c.pid === FATHER));
		}
	});

	test("his brothers: one to hug him if nobody else of his is second to, the rest in the table's other chairs - nobody twice", () => {
		for (const [i, take] of takes().entries()) {
			for (const real of [[BRO], [BRO, BRO2], [DAD, BRO, BRO2]]) {
				const s = night(90 + i, { hgt: 80, real }, take);
				const name = `${take.hugger}+${take.other} with ${real.length}`;
				const there = real.filter((r) => s.cast!.some((m) => is(m, r)));
				for (const r of real) {
					assert.isAtMost(s.cast!.filter((m) => is(m, r)).length, 1, name);
				}
				// His father always; a brother whenever there is a chair for
				// him: the table's other chair, and to hug him second if nobody
				// else of his is to.
				const dad = real.includes(DAD);
				const second =
					(dad ? take.hugger === "dad" : true) &&
					(take.other === "brother" || take.other === "none");
				const brothers = real.filter((r) => r.who === "brother");
				const sat = there.filter((r) => r.who === "brother");
				assert.strictEqual(
					sat.length,
					Math.min(brothers.length, second ? 2 : 1),
					name,
				);
				if (dad) {
					assert.include(there, DAD, name);
				}
				// The eldest of them first.
				assert.include(there, BRO, name);
				assert.strictEqual(s.take.other === "brother", second, name);
				// One of them in the other chair: himself there, one of the
				// room's people.
				const guest = s.cast!.find((m) => m.pid === GUEST_PID)!;
				assert.strictEqual(
					brothers.some((r) => is(guest, r)),
					sat.length > (second ? 1 : 0),
					name,
				);
				assert.isTrue(guest.extra);
				assert.strictEqual(
					s.cast!.filter((m) => m.pid === BROTHER).length,
					s.take.other === "brother" ? 1 : 0,
				);
			}
		}
	});

	test("as he is that night: his own face, the years since he played on it", () => {
		const young = realFace(BRO);
		assert.deepEqual(young, {
			...BRO.face,
			accessories: { id: "none" },
		});
		assert.deepEqual(realFace(DAD), realFace(DAD));
		let gray = 0;
		for (let pid = 1; pid < 80; pid++) {
			const was = man(pid, "dad", 0).face;
			const at = (age: number) => realFace({ ...man(pid, "dad", age) });
			const old = at(62);
			// Himself still: his hair as he wears it, his skin, his eyes, his
			// nose, his mouth, the shape of his head.
			for (const f of [
				"eye",
				"nose",
				"mouth",
				"head",
				"ear",
				"eyebrow",
			] as const) {
				assert.deepEqual(old[f], was[f]);
			}
			assert.strictEqual(old.hair.id, was.hair.id);
			assert.strictEqual(old.body.color, was.body.color);
			// Gray, lined, no lighter - and more of it the older he is.
			assert.notStrictEqual(old.hair.color, was.hair.color);
			assert.notStrictEqual(old.eyeLine.id, "none");
			assert.notStrictEqual(old.smileLine.id, "none");
			assert.notStrictEqual(old.miscLine.id, "none");
			assert.isAtLeast(old.fatness, was.fatness);
			assert.isAtLeast(old.smileLine.size, at(46).smileLine.size);
			if (at(44).hair.color !== was.hair.color) {
				gray++;
			}
		}
		assert.isAbove(gray, 40);
	});

	test("on the clock: a brother still on the board himself is at a table of his own", () => {
		// (Two of them whose tables are not the one table.)
		const at = (pid: number) => placesOf(takeOf(pid)).table;
		const a = 7;
		const b = [8, 9, 10, 11, 12, 13].find(
			(pid) => at(pid).x !== at(a).x || at(pid).y !== at(a).y,
		)!;
		const twins = [
			{ pid: a, real: [{ ...BRO, pid: b }, DAD] },
			{ pid: b, real: [{ ...BRO2, pid: a }, DAD] },
		];
		const s = stageOnTheClock(twins);
		assert.deepEqual(s.seated, [a, b]);
		for (const m of s.cast!) {
			assert.isFalse(is(m, BRO) || is(m, BRO2));
		}
		// (Nor their father at both: at the first of theirs, and nobody in
		// his place at the other.)
		assert.strictEqual(s.cast!.filter((m) => is(m, DAD)).length, 1);
		// And one who is not: at his.
		const one = stageOnTheClock([{ pid: a, real: [BRO] }, { pid: b }]);
		assert.isAbove(
			[
				...one.cast!,
				...withGuests(one, { seed: "2026", span: 60_000 }).cast!,
			].filter((m) => is(m, BRO)).length,
			0,
		);
	});
});
