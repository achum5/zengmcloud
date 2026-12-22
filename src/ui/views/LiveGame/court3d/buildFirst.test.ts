import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";

// WHETHER THE REST OF A GAME IS BUILT BESIDE ITS PICTURE (see buildFirst.ts):
// on a phone on trial (see fastStart.ts), but for one whose page went with
// both up - each page here
// a fresh one, what is kept on the device kept between them.
describe("3D: room to build beside the picture", () => {
	let kept: Map<string, string>;
	const page = async () => {
		vi.resetModules();
		const { tellHere } = await import("./here.ts");
		tellHere({ coarse: true, dpr: 3, build: "test" });
		return {
			...(await import("./buildFirst.ts")),
			...(await import("./held.ts")),
		};
	};
	beforeEach(() => {
		kept = new Map([["court3dFastStart", "1"]]);
		vi.useFakeTimers({ now: 1_800_000_000_000 });
		vi.stubGlobal("localStorage", {
			getItem: (k: string) => kept.get(k) ?? null,
			setItem: (k: string, v: string) => kept.set(k, v),
			removeItem: (k: string) => kept.delete(k),
		});
		const heard = { addEventListener() {}, removeEventListener() {} };
		vi.stubGlobal("document", { visibilityState: "visible", ...heard });
		vi.stubGlobal("window", heard);
	});
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
		vi.resetModules();
	});

	test("the page gone with a builder up beside it: whole first from the next game on, for a day", async () => {
		const first = await page();
		assert.isTrue(first.buildsBesideHere());
		first.watchPageGone("game 1");
		first.workerUp({}, "builder");
		// (Nothing told of its going: the next page finds the note.)
		const next = await page();
		assert.isFalse(next.buildsBesideHere());
		// (And the one after it, the game on it played through.)
		next.watchPageGone("game 2")();
		assert.isFalse((await page()).buildsBesideHere());
		vi.advanceTimersByTime(25 * 60 * 60 * 1000);
		assert.isTrue((await page()).buildsBesideHere());
	});
	test("a phone that has not asked for it: every game whole first", async () => {
		kept.delete("court3dFastStart");
		assert.isFalse((await page()).buildsBesideHere());
	});
	test("asked for again after the page went: tried again", async () => {
		kept.set("court3dNoRoomBeside", String(Date.now()));
		assert.isFalse((await page()).buildsBesideHere());
		const { setFastStart } = await import("./fastStart.ts");
		setFastStart(true);
		assert.isTrue((await page()).buildsBesideHere());
		setFastStart(false);
		assert.isFalse((await page()).buildsBesideHere());
	});
	test("gone with the picture alone, its builder done: not the builder's doing", async () => {
		const first = await page();
		first.watchPageGone("game 1");
		const builder = {};
		first.workerUp(builder, "builder");
		first.workerDown(builder);
		assert.isTrue((await page()).buildsBesideHere());
	});
	test("a game left, a builder still up: nothing kept", async () => {
		const first = await page();
		const left = first.watchPageGone("game 1");
		first.workerUp({}, "builder");
		left();
		assert.isTrue((await page()).buildsBesideHere());
	});
	test("gone with two games' pictures up: one at a time for a day, the builder's trial as it was", async () => {
		kept.set("court3dTwoGames", "1");
		const first = await page();
		const { gamesAtOnce } = await import("./severalGames.ts");
		assert.strictEqual(gamesAtOnce(), 2);
		first.watchPageGone("game 1");
		first.watchPageGone("game 2");
		first.workerUp({}, "builder");
		const next = await page();
		assert.isTrue(next.buildsBesideHere());
		const now = (await import("./severalGames.ts")).gamesAtOnce;
		assert.strictEqual(now(), 1);
		vi.advanceTimersByTime(25 * 60 * 60 * 1000);
		assert.strictEqual(now(), 2);
	});
	test("a phone not on trial shows one game at a time", async () => {
		await page();
		const { gamesAtOnce, twoGames } = await import("./severalGames.ts");
		assert.strictEqual(gamesAtOnce(), 1);
		twoGames.set(true);
		assert.strictEqual(gamesAtOnce(), 2);
		const { tellHere } = await import("./here.ts");
		tellHere({ coarse: false, dpr: 1, build: "test" });
		twoGames.set(false);
		assert.isAbove(gamesAtOnce(), 2);
	});

	// SEVERAL GAMES BUILT FIRST (see buildFirst.ts joinBuildLine).
	const settle = async () => {
		for (let i = 0; i < 20; i++) {
			await Promise.resolve();
		}
	};
	const all = () => Promise.resolve(1);
	test("two games opened together: one built after the other, up together", async () => {
		kept.delete("court3dFastStart");
		const { joinBuildLine } = await page();
		const said: string[] = [];
		const open = (gid: number) => {
			const ac = new AbortController();
			const line = joinBuildLine(gid, ac.signal);
			void line.turn(all).then(() => said.push(`${gid} built now`));
			return {
				ac,
				line,
				up: () => line.built().then(() => said.push(`${gid} up`)),
			};
		};
		const a = open(1);
		const b = open(2);
		await settle();
		assert.deepEqual(said, ["1 built now"]);
		assert.isTrue(a.line.withOthers());
		void a.up();
		await settle();
		assert.deepEqual(said, ["1 built now", "2 built now"]);
		void b.up();
		await settle();
		assert.sameMembers(said.slice(2), ["1 up", "2 up"]);
	});
	test("one let go of on the way holds nobody up", async () => {
		kept.delete("court3dFastStart");
		const { joinBuildLine } = await page();
		const said: string[] = [];
		const a = new AbortController();
		const b = new AbortController();
		joinBuildLine(1, a.signal);
		const second = joinBuildLine(2, b.signal);
		void second
			.turn(all)
			.then(() => second.built())
			.then(() => said.push("2 up"));
		await settle();
		assert.deepEqual(said, []);
		a.abort();
		await settle();
		assert.deepEqual(said, ["2 up"]);
	});
	test("not beside another game's picture, but on trial", async () => {
		for (const trial of [false, true]) {
			if (trial) {
				kept.set("court3dFastStart", "1");
			} else {
				kept.delete("court3dFastStart");
			}
			const { joinBuildLine, watchPageGone } = await page();
			const gone = watchPageGone("game 1");
			let begun = false;
			const line = joinBuildLine(2, new AbortController().signal);
			void line.turn(all).then(() => {
				begun = true;
			});
			await settle();
			assert.strictEqual(begun, trial);
			assert.isTrue(line.withOthers());
			gone();
			await settle();
			assert.isTrue(begun);
		}
	});
	test("one saved on the device waits on nobody: nothing of it to build", async () => {
		kept.delete("court3dFastStart");
		const { joinBuildLine, watchPageGone } = await page();
		const gone = watchPageGone("game 1");
		let up = false;
		const line = joinBuildLine(2, new AbortController().signal);
		void line
			.turn(() => Promise.resolve(0))
			.then(() => line.built())
			.then(() => {
				up = true;
			});
		await settle();
		assert.isTrue(up);
		gone();
	});
});
