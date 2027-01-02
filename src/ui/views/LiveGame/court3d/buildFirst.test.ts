import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";

// WHETHER THE REST OF A GAME IS BUILT BESIDE ITS PICTURE (see buildFirst.ts):
// on every phone but one whose page went with both up - each page here a
// fresh one, what is kept on the device kept between them.
describe("3D: room to build beside the picture", () => {
	let kept: Map<string, string>;
	const page = async () => {
		// (One gone takes what it had running with it.)
		vi.useFakeTimers({ now: Date.now() });
		vi.resetModules();
		const { tellHere } = await import("./here.ts");
		tellHere({ coarse: true, dpr: 3, build: "test" });
		return {
			...(await import("./buildFirst.ts")),
			...(await import("./builderRoom.ts")),
			...(await import("./held.ts")),
		};
	};
	const noRoomBeside = () => {
		kept.set("court3dNoRoomBeside", String(Date.now()));
	};
	beforeEach(() => {
		kept = new Map();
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

	test("the page gone with a builder up beside it: never the two at once from the next game on, for a day", async () => {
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
	test("gone with the picture alone, its builder done: not the builder's doing", async () => {
		const first = await page();
		first.watchPageGone("game 1");
		const builder = {};
		first.workerUp(builder, "builder");
		first.workerDown(builder);
		assert.isTrue((await page()).buildsBesideHere());
	});
	// (See builderRoom.ts.)
	test("gone while a game was built, no picture up: two builders at it, one at a time for a day", async () => {
		const first = await page();
		assert.isTrue(first.twoBuildHere());
		first.watchFirstBuilt("game 1");
		const two = [{}, {}];
		for (const w of two) {
			first.workerUp(w, "builder");
		}
		// (One of them put down for a fresh one as it went: all the same.)
		first.workerDown(two[0]!);
		const next = await page();
		assert.isTrue(next.buildsBesideHere());
		assert.isFalse(next.twoBuildHere());
		// (Its game built, and the page opened again: as it was.)
		const over = next.watchFirstBuilt("game 2");
		next.workerUp({}, "builder");
		over();
		assert.isFalse((await page()).twoBuildHere());
		vi.advanceTimersByTime(25 * 60 * 60 * 1000);
		assert.isTrue((await page()).twoBuildHere());
	});
	test("built, left or in the background as the page goes, or one builder alone at it: not the two of them", async () => {
		const twoUp = async () => {
			const p = await page();
			const over = p.watchFirstBuilt("game 1");
			p.workerUp({}, "builder");
			p.workerUp({}, "builder");
			return { ...p, over };
		};
		(await twoUp()).over();
		assert.isTrue((await page()).twoBuildHere());
		// (Its picture up by then, no builder beside it: the picture's.)
		const up = await page();
		const over = up.watchFirstBuilt("game 1");
		const builders = [{}, {}];
		for (const w of builders) {
			up.workerUp(w, "builder");
		}
		for (const w of builders) {
			up.workerDown(w);
		}
		up.watchPageGone("game 1");
		over();
		const next = await page();
		assert.isTrue(next.twoBuildHere());
		assert.isTrue(next.buildsBesideHere());
		assert.isTrue(await bare());
		next.watchFirstBuilt("game 2");
		next.workerUp({}, "builder");
		assert.isTrue((await page()).twoBuildHere());
	});
	test("no room for a builder beside its picture: none for two of them either", async () => {
		noRoomBeside();
		assert.isFalse((await page()).twoBuildHere());
	});
	test("short of memory with two builders up: one at a time from then on, eased or not", async () => {
		const p = await page();
		const { tellMemoryShort } = await import("./memory.ts");
		p.workerUp({}, "builder");
		tellMemoryShort(true);
		tellMemoryShort(false);
		assert.isTrue(p.twoBuildHere());
		p.workerUp({}, "builder");
		tellMemoryShort(true);
		assert.isFalse(p.twoBuildHere());
		tellMemoryShort(false);
		assert.isFalse(p.twoBuildHere());
		assert.isTrue(p.buildsBesideHere());
		assert.isFalse((await page()).twoBuildHere());
	});
	// (Its frames on a thread of their own: a phone's always are.)
	const ahead = async () => (await import("./courtHost.ts")).courtThreadAsked();
	const bare = async () => (await import("./detail.ts")).detailBareNow();
	test("gone with a builder and the frames' thread both up: the builder's doing", async () => {
		const first = await page();
		first.watchPageGone("game 1");
		first.workerUp({}, "court");
		first.workerUp({}, "builder");
		const next = await page();
		assert.isFalse(next.buildsBesideHere());
		assert.isTrue(await ahead());
		assert.isFalse(await bare());
	});
	test("gone with its picture alone: bare while the next page is open, its thread kept however often", async () => {
		const first = await page();
		first.watchPageGone("game 1");
		first.workerUp({}, "court");
		const next = await page();
		assert.isTrue(next.buildsBesideHere());
		assert.isTrue(await ahead());
		assert.isTrue(await bare());
		// (Played through, and the page opened again: as it was.)
		next.watchPageGone("game 2")();
		const third = await page();
		assert.isTrue(third.buildsBesideHere());
		assert.isFalse(await bare());
		// (Gone, and gone again as bare as it gets.)
		third.watchPageGone("game 3");
		third.workerUp({}, "court");
		const fourth = await page();
		fourth.watchPageGone("game 4");
		fourth.workerUp({}, "court");
		assert.isTrue(await ahead());
		(await page()).buildsBesideHere();
		assert.isTrue(await ahead());
		assert.isTrue(await bare());
	});
	test("a phone put on the page's own for a day by an earlier build: on its thread again", async () => {
		kept.set("court3dNoRoomThread", String(Date.now()));
		(await page()).buildsBesideHere();
		assert.isTrue(await ahead());
		assert.isFalse(kept.has("court3dNoRoomThread"));
	});
	test("a phone an earlier build had its frames on the page of: on their thread again, its room beside a builder found out anew", async () => {
		kept.set("court3dNoRoomAhead", String(Date.now()));
		noRoomBeside();
		assert.isTrue((await page()).buildsBesideHere());
		assert.isTrue(await ahead());
		assert.isFalse(kept.has("court3dNoRoomAhead"));
		// (Once only.)
		noRoomBeside();
		assert.isFalse((await page()).buildsBesideHere());
	});
	// (See NO ROOM FOR THE TWO: told before the page is gone.)
	test("short of memory for ten seconds with a builder beside the picture: told once, never the two at once from then on", async () => {
		const p = await page();
		const { tellMemoryShort } = await import("./memory.ts");
		let told = 0;
		p.whenNoRoomBeside(() => {
			told += 1;
		});
		const left = p.watchPageGone("game 1");
		const builder = {};
		// (Short a moment at a time, or with no builder: not that.)
		p.workerUp(builder, "builder");
		for (let i = 0; i < 5; i++) {
			tellMemoryShort(true);
			vi.advanceTimersByTime(6000);
			tellMemoryShort(false);
			vi.advanceTimersByTime(2000);
		}
		p.workerDown(builder);
		tellMemoryShort(true);
		vi.advanceTimersByTime(60_000);
		assert.strictEqual(told, 0);
		assert.isTrue(p.buildsBesideHere());
		// (One put down for a fresh one meanwhile: all the same.)
		p.workerUp(builder, "builder");
		vi.advanceTimersByTime(6000);
		p.workerDown(builder);
		vi.advanceTimersByTime(1500);
		p.workerUp({}, "builder");
		vi.advanceTimersByTime(6000);
		assert.strictEqual(told, 1);
		assert.isFalse(p.buildsBesideHere());
		vi.advanceTimersByTime(60_000);
		assert.strictEqual(told, 1);
		left();
		assert.isFalse((await page()).buildsBesideHere());
	});
	// (See A BREATHER.)
	test("short of memory for half a minute with nothing built beside the picture: a breather, barer from then on, and none again soon", async () => {
		const p = await page();
		const { tellMemoryShort } = await import("./memory.ts");
		const { detailNow, BARE_STEP, LEAN_STEP } = await import("./detail.ts");
		let told = 0;
		p.whenBreather(() => {
			told += 1;
		});
		p.watchPageGone("game 1");
		// (As long as any of the logs' games was, and eased: not that.)
		tellMemoryShort(true);
		vi.advanceTimersByTime(24_000);
		tellMemoryShort(false);
		vi.advanceTimersByTime(2000);
		tellMemoryShort(true);
		vi.advanceTimersByTime(24_000);
		assert.strictEqual(told, 0);
		assert.deepEqual(detailNow(), LEAN_STEP);
		vi.advanceTimersByTime(8000);
		assert.strictEqual(told, 1);
		assert.deepEqual(detailNow(), BARE_STEP);
		// (Over once it eases, and not before it has had a moment.)
		let over = false;
		void p.breathe(new AbortController().signal).then(() => {
			over = true;
		});
		await vi.advanceTimersByTimeAsync(5000);
		assert.isFalse(over);
		tellMemoryShort(false);
		await vi.advanceTimersByTimeAsync(10);
		assert.isTrue(over);
		tellMemoryShort(true);
		vi.advanceTimersByTime(100_000);
		assert.strictEqual(told, 1);
		vi.advanceTimersByTime(30_000);
		assert.strictEqual(told, 2);
	});
	test("a breather that never eases: over all the same", async () => {
		const p = await page();
		const { tellMemoryShort } = await import("./memory.ts");
		tellMemoryShort(true);
		let over = false;
		void p.breathe(new AbortController().signal).then(() => {
			over = true;
		});
		await vi.advanceTimersByTimeAsync(19_000);
		assert.isFalse(over);
		await vi.advanceTimersByTimeAsync(2000);
		assert.isTrue(over);
	});
	test("a game left, a builder still up: nothing kept", async () => {
		const first = await page();
		const left = first.watchPageGone("game 1");
		first.workerUp({}, "builder");
		left();
		assert.isTrue((await page()).buildsBesideHere());
	});
	test("gone with two games' pictures up: one at a time for a day, the builder beside one as it was", async () => {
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
		noRoomBeside();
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
		noRoomBeside();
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
	test("beside another game's picture only with room for both", async () => {
		for (const room of [false, true]) {
			if (room) {
				kept.delete("court3dNoRoomBeside");
			} else {
				noRoomBeside();
			}
			const { joinBuildLine, watchPageGone } = await page();
			const gone = watchPageGone("game 1");
			let begun = false;
			const line = joinBuildLine(2, new AbortController().signal);
			void line.turn(all).then(() => {
				begun = true;
			});
			await settle();
			assert.strictEqual(begun, room);
			assert.isTrue(line.withOthers());
			gone();
			await settle();
			assert.isTrue(begun);
		}
	});
	test("never beside two pictures, room for one or not", async () => {
		const { joinBuildLine, watchPageGone } = await page();
		const gone = [watchPageGone("game 1"), watchPageGone("game 2")];
		let on = false;
		const line = joinBuildLine(3, new AbortController().signal);
		void line
			.turn(() => Promise.resolve(1))
			.then(() => {
				on = true;
			});
		await settle();
		assert.isFalse(on);
		gone[0]!();
		await settle();
		assert.isTrue(on);
		gone[1]!();
	});
	test("one saved on the device waits on nobody: nothing of it to build", async () => {
		noRoomBeside();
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
