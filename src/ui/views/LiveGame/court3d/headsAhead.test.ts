import { generate } from "facesjs";
import { assert, test, vi } from "vitest";

// (What is asked to be made, in order.)
const asked: object[] = [];
const faces = new Map<number, object>();
vi.mock("./faces.ts", () => ({
	headAhead: async (face: object) => {
		asked.push(face);
	},
}));
vi.mock("./aheadAsk.ts", () => ({ whenFree: async () => undefined }));
vi.mock("../../../util/toWorker.ts", () => ({
	toWorker: async (
		_: string,
		_name: string,
		want: { pid: number; season: number }[],
	) =>
		Object.fromEntries(
			want.map(({ pid, season }) => {
				const face = generate();
				faces.set(pid, face);
				return [`${pid}:${season}`, { face }];
			}),
		),
}));

const { headsNext } = await import("./headsAhead.ts");

const team = (tid: number, pids: number[]) => ({
	tid,
	region: `Town ${tid}`,
	name: "Team",
	abbrev: `T${tid}`,
	colors: ["#111111", "#222222", "#333333"],
	players: pids.map((pid) => ({ pid })),
});

test("games still to be played: every one's men before anybody's crew, the first game's first", async () => {
	headsNext([
		{ gid: 1, season: 2026, teams: [team(0, [1, 2]), team(1, [3])] },
		{ gid: 2, season: 2026, teams: [team(2, [4]), team(3, [5])] },
	]);
	await vi.waitFor(() => {
		// (Two games' five men, six officials, four coaches - and their crews.)
		assert.isAbove(asked.length, 40);
	});
	const at = (pid: number) =>
		asked.findIndex(
			(face) =>
				JSON.stringify((face as any).head) ===
					JSON.stringify((faces.get(pid) as any).head) &&
				JSON.stringify((face as any).nose) ===
					JSON.stringify((faces.get(pid) as any).nose),
		);
	for (const pid of [1, 2, 3]) {
		assert.isBelow(at(pid), 3);
	}
	for (const pid of [4, 5]) {
		assert.isAtLeast(at(pid), 8);
		assert.isBelow(at(pid), 10);
	}
});
