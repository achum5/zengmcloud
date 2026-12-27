import { assert, beforeAll, test } from "vitest";
import type { Look } from "../court3d/figure.ts";
import { compileField, type FieldTimeline } from "./director.ts";
import { momentAt, playAt } from "./evaluate.ts";
import { gridironBody } from "./gridiron.ts";
import { sidelineDress, sidelineMen } from "./gridironSideline.ts";
import { fieldKit } from "./kit.ts";
import { sidelineAt, sidelineFor } from "./sideline.ts";
import { simGames } from "./testGames.ts";

let tl: FieldTimeline;
let men: ReturnType<typeof sidelineFor>;
beforeAll(async () => {
	const [game] = await simGames([23]);
	tl = compileField({ events: game!.events, players: game!.roster, gid: 23 });
	men = sidelineFor(game!.roster, 23);
});
const as = { body: gridironBody(74, 230), look: {} as Look };
const at = (t: number) =>
	sidelineAt(men, tl, { t, play: playAt(tl, t), players: [] });
const T = () => tl.plays[10]!.snap;

test("everybody on the sidelines but those in the play, each once, as told", () => {
	const crowd = at(T());
	const all = sidelineMen(
		crowd,
		() => false,
		() => as,
	);
	assert.isAtLeast(all.length, 80);
	assert.equal(new Set(all.map((m) => m.pid)).size, all.length);
	const inIt = new Set(momentAt(tl, T()).players.map((p) => p.id));
	const rest = sidelineMen(
		crowd,
		(id) => inIt.has(id),
		() => as,
	);
	assert.isFalse(rest.some((m) => inIt.has(m.pid)));
	assert.equal(
		sidelineMen(
			crowd,
			() => false,
			(st) => (st.team === 0 ? as : undefined),
		).length,
		crowd.filter((st) => st.team === 0).length,
	);
});

test("a man standing there good as he was till he turns, one at something not for long", () => {
	for (const m of sidelineMen(
		at(T()),
		() => false,
		() => as,
	)) {
		assert.isAbove(m.good, 0);
		if (/^(sit|stand|onHips|armsFolded|hands)\|/.test(m.at)) {
			continue;
		}
		assert.isBelow(m.good, 1000, m.at);
	}
	const still = sidelineMen(
		at(T()),
		() => false,
		() => as,
	).filter((m) => m.good === Infinity);
	assert.isAtLeast(still.length, 40);
});

test("coaches and staff in the team's own, the same man the same all game", () => {
	const kit = fieldKit(["#7a1f2b", "#e6b422", "#ffffff"], "home");
	for (const coach of [true, false]) {
		for (const id of ["-101", "-125"]) {
			const d = sidelineDress(kit, id, coach);
			assert.deepEqual(d, sidelineDress(kit, id, coach));
			assert.exists(d.champCap);
		}
	}
});
