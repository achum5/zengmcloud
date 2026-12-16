// THE 3D GAME'S MEMORY HELD TO A PHONE'S BUDGET. Safari gives a tab one
// allowance for everything in it - the page, every worker, the pictures on
// the card - and past about half of it every clean-up of the page's memory
// stops the whole page; past all of it iOS reloads the page. So the whole
// tab is held to a budget sized for a 6 GB iPhone ("3D on iPhones: the big
// picture", 2026-12-16), each holder to a share of it (BUDGET), and this
// plays what a phone does - a game watched from the tip, then a night's
// Nightly Recap, game after game on one page - in WebKit at an iPhone's
// size, and says what each holder took at its most. Any holder over its
// share, or the whole tab over its line: it fails (exit 1).
//
// Where each holder's number comes from:
// - the tab: the web process's own memory (Private_Dirty). WebKit here
//   draws in software, so the card's pictures are in the process too - as
//   on an iPhone, where the card's memory is charged to the tab.
// - each JavaScript engine - the page's, the game builders', the heads
//   worker's, the league's: its heap as the engine tells it at each
//   clean-up (JSC_logGC; what it had grown to, garbage and all, as the
//   phone counts it), each told apart by the worker the page started just
//   before its first clean-up (noted by NOTE_WORKERS).
// - what the 3D counts it holds (court3d/held.ts: the "memory held" lines
//   in its log): the card, 2D canvases and pictures, the staged game,
//   heads, sound. An engine's heap counts what it was told is held
//   outside it (a canvas's pixels, the card's pictures): those are taken
//   off the page's, to leave its own JavaScript.
// - code and the rest: the tab, less every engine's heap, the pictures and
//   the sound.
// WebKit on a computer, not an iPhone: good for holding each change to the
// budget and for comparing holders, not as a phone's exact totals (its
// software card keeps more than a phone's).
//
// From the repo root, with a build served (node --run build && node --run
// preview: port 3000) and WebKit installed (npx playwright install webkit;
// npx playwright install-deps webkit):
//   node tools/court3d-memory/budget.ts setup
//     once: a league, three days played, kept as the base each run starts
//     from a copy of (--base, default /tmp/court3d-memory/base).
//   node tools/court3d-memory/budget.ts run [--game 240] [--clips 6]
//     [--length medium] [--night 2026/2] [--recap 1200] [--out <dir>/run.json]
//     a game watched for --game s, then the recap of the night --night
//     (season/day: the base's 12-game night) at --length, for --clips games
//     (at most --recap s). Fails (exit 1) over the budget.
//   node tools/court3d-memory/budget.ts judge [run.json]
//     a run kept, judged again.

/* global document, window, Worker, SharedWorker, WorkerOptions */
import {
	cpSync,
	existsSync,
	mkdirSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import path from "node:path";
import type { BrowserContext, Page } from "playwright";
import {
	PHONE_PAGE_MB,
	PHONE_TAB_MB,
} from "../../src/ui/views/LiveGame/court3d/phoneBudget.ts";

// THE BUDGET (MB): each holder's share of a phone's tab, the one table the
// 3D holds itself to in the game (src/.../court3d/phoneBudget.ts) - the
// page's own holders and the rest of the tab. (Here "canvases" is the 2D
// canvases and the pictures painted from, as one.) And the whole tab's
// lines: 1.1 GB at a game's start, 1 GB in play.
export const BUDGET = {
	builders: PHONE_TAB_MB.builders,
	pageJs: PHONE_TAB_MB.pageJs,
	card: PHONE_PAGE_MB.card,
	code: PHONE_TAB_MB.code,
	league: PHONE_TAB_MB.league,
	heads: PHONE_PAGE_MB.heads,
	canvases: PHONE_PAGE_MB.canvases + PHONE_PAGE_MB.pictures,
	sound: PHONE_TAB_MB.sound,
} as const;
export const TAB = { start: 1100, play: 1000 } as const;
type Holder = keyof typeof BUDGET;

const URL0 = process.env.BUDGET_URL ?? "http://localhost:3000";
const args = process.argv.slice(2);
const opt = (name: string, d: string) => {
	const i = args.indexOf(`--${name}`);
	return i >= 0 && args[i + 1] !== undefined ? args[i + 1]! : d;
};
const DIR = opt("dir", "/tmp/court3d-memory");
const BASE = opt("base", path.join(DIR, "base"));
// (How long a game's start is: its pregame, the first part staged, the
// game up - on a phone up to a minute; then it is in play.)
const START_MS = 90_000;

const say = (s: string) => {
	process.stdout.write(`${s}\n`);
};
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const median = (xs: number[]) => {
	const s = [...xs].sort((a, b) => a - b);
	return s.length === 0 ? 0 : s[Math.floor(s.length / 2)]!;
};

// EACH ENGINE'S CLEAN-UPS, as WebKit's own log has them (JSC_logGC=1),
// handed on by Playwright's (DEBUG=pw:browser) - kept here, not printed:
// "<time> pw:browser [pid=…][err] [GC<0x…>: START M <heap>kb => <kind>, …"
// then "… => <live>kb, p=… END]".
type Gc = { t: number; vm: string; before: number; live: number; kind: string };
const gcs: Gc[] = [];
const opened = new Map<string, { kb: number; kind: string }>();
const heard = (line: string) => {
	const m = /^(\S+) pw:browser .*\[GC<(0x[\da-f]+)>: (.*)$/.exec(line);
	if (!m) {
		return;
	}
	const [, at, vm, rest] = m as unknown as [string, string, string, string];
	const start = /START \S+ (\d+)kb => (\w+)/.exec(rest);
	if (start) {
		opened.set(vm, { kb: Number(start[1]), kind: start[2]! });
	}
	const end = /=> (\d+)kb, p=/.exec(rest);
	const o = opened.get(vm);
	if (end && o) {
		opened.delete(vm);
		gcs.push({
			t: Date.parse(at),
			vm,
			before: o.kb / 1024,
			live: Number(end[1]) / 1024,
			kind: o.kind,
		});
	}
};
const hearGcs = () => {
	process.env.DEBUG = "pw:browser";
	const write = process.stderr.write.bind(process.stderr);
	let rest = "";
	process.stderr.write = ((chunk: string | Uint8Array, ...more: unknown[]) => {
		const s = rest + String(chunk);
		if (!s.includes("pw:browser")) {
			return (write as (...a: unknown[]) => boolean)(chunk, ...more);
		}
		const lines = s.split("\n");
		rest = lines.pop() ?? "";
		for (const line of lines) {
			heard(line);
		}
		return true;
	}) as typeof process.stderr.write;
};

// The phone, and WebKit (loaded once its log is to be heard: see hearGcs).
const browser = async () => {
	const pw = await import("playwright");
	const phone = { ...pw.devices["iPhone 15 Pro"] } as Record<string, unknown>;
	delete phone.defaultBrowserType;
	return { webkit: pw.webkit, phone };
};

const clearNotes = (page: Page) =>
	page
		.evaluate(() => {
			for (const e of document.querySelectorAll(".notification-container")) {
				e.remove();
			}
		})
		.catch(() => {});

// ONCE: a league played into its regular season, three days of it - a
// night's games to recap, more to watch. Each run starts from a copy.
const setup = async () => {
	const { webkit } = await browser();
	// (--resume: the league there already, played on from where it is.)
	const resume = args.includes("--resume") && existsSync(BASE);
	if (!resume) {
		rmSync(BASE, { recursive: true, force: true });
		mkdirSync(BASE, { recursive: true });
	}
	const ctx = await webkit.launchPersistentContext(BASE, {
		viewport: { width: 1280, height: 900 },
	});
	const page = ctx.pages()[0] ?? (await ctx.newPage());
	page.on("dialog", (d) => {
		void d.accept();
	});
	if (resume) {
		await page.goto(`${URL0}/l/1`, { waitUntil: "domcontentloaded" });
	} else {
		await page.goto(`${URL0}/new_league`, { waitUntil: "domcontentloaded" });
		await sleep(8000);
		await clearNotes(page);
		await page
			.getByRole("button", { name: /create league/i })
			.first()
			.click({ force: true });
		await page.waitForURL(/\/l\/\d+/, { timeout: 300_000 });
	}
	say(`league at ${page.url()}`);
	await sleep(8000);
	await clearNotes(page);
	// (Played till the menu has "One day" again, and no "Stop": the day,
	// or the days up to the season, done.)
	const play = async (label: RegExp) => {
		await clearNotes(page);
		await page.locator("#play-button").first().click({ force: true });
		await sleep(800);
		await page.getByText(label).first().click({ force: true });
		for (let i = 0; i < 300; i++) {
			await sleep(3000);
			await page.locator("#play-button").first().click({ force: true });
			await sleep(500);
			const items = await page
				.locator(".dropdown-menu.show")
				.first()
				.innerText()
				.catch(() => "");
			await page.keyboard.press("Escape").catch(() => {});
			if (/one day/i.test(items) && !/stop/i.test(items)) {
				return;
			}
		}
		throw new Error(`still playing: ${label}`);
	};
	const top = (await page.locator("body").innerText()).slice(0, 1500);
	if (!/regular season/i.test(top) || /preseason/i.test(top)) {
		await play(/until regular season/i);
	}
	say("regular season");
	for (let d = 0; d < 3; d++) {
		await play(/^one day\s*(alt\+p)?$/i);
		say(`day ${d + 1} played`);
	}
	await sleep(5000);
	await ctx.close();
	say(`base kept at ${BASE}`);
};

// THE TAB: the web process's own memory (MB) - the busiest one, the others
// blank pages.
const tabMb = () => {
	let most = 0;
	for (const pid of readdirSync("/proc").filter((p) => /^\d+$/.test(p))) {
		try {
			const cmd = readFileSync(`/proc/${pid}/cmdline`, "utf8");
			if (!/WPEWebProcess|WebKitWebProcess/.test(cmd)) {
				continue;
			}
			const r = readFileSync(`/proc/${pid}/smaps_rollup`, "utf8");
			most = Math.max(
				most,
				Number(/Private_Dirty:\s+(\d+)/.exec(r)?.[1] ?? 0) / 1024,
			);
		} catch {
			// (Gone.)
		}
	}
	return most;
};

// THE WORKERS THE PAGE STARTED AND PUT DOWN, noted as they are (run in the
// page before anything of it: each Worker and SharedWorker made - its
// script, when - and each put down, or gone with the page it was made on).
// Kept for the tab (sessionStorage) from page to page.
type Note = {
	t: number;
	url: string;
	name: string;
	shared: boolean;
	end?: number;
};
const NOTE_WORKERS = () => {
	type N = {
		t: number;
		url: string;
		name: string;
		shared: boolean;
		end?: number;
	};
	const KEY = "__budgetWorkers";
	const notes = JSON.parse(sessionStorage.getItem(KEY) ?? "[]") as N[];
	const keep = () => {
		sessionStorage.setItem(KEY, JSON.stringify(notes));
	};
	const mine: N[] = [];
	const noted = (n: N) => {
		notes.push(n);
		mine.push(n);
		keep();
	};
	window.addEventListener("pagehide", () => {
		for (const n of mine) {
			n.end ??= Date.now();
		}
		keep();
	});
	const W = window.Worker;
	if (W) {
		const Noted = function (url: string | URL, opts?: WorkerOptions) {
			const w = new W(url, opts);
			const note: N = {
				t: Date.now(),
				url: String(url),
				name: opts?.name ?? "",
				shared: false,
			};
			noted(note);
			const end = w.terminate.bind(w);
			w.terminate = () => {
				note.end ??= Date.now();
				keep();
				end();
			};
			return w;
		};
		Noted.prototype = W.prototype;
		window.Worker = Noted as unknown as typeof Worker;
	}
	const S = window.SharedWorker;
	if (S) {
		const Noted = function (url: string | URL, opts?: string | WorkerOptions) {
			const w = new S(url, opts);
			noted({
				t: Date.now(),
				url: String(url),
				name: typeof opts === "string" ? opts : (opts?.name ?? ""),
				shared: true,
			});
			return w;
		};
		Noted.prototype = S.prototype;
		window.SharedWorker = Noted as unknown as typeof SharedWorker;
	}
};
const roleOf = (n: Note): string =>
	/\/heads[.-]/.test(n.url)
		? "heads"
		: /\/court[.-]/.test(n.url)
			? n.name === "courtDraws"
				? "court"
				: "builder"
			: /\/worker[.-]/.test(n.url)
				? "league"
				: "other";

// EACH ENGINE NAMED, as its clean-ups come: the first to clean up, the
// page's; one cleaning up for the first time, the worker started latest
// before then and not named yet, not put down before it. One that cleans up
// past its worker's end (and the slack for its last) is another engine at
// the same address - a worker put down, the next one up where it was.
// (Two started together can come out the other way round: a builder's heap
// runs to hundreds of MB, the heads' to tens - its "most" in the report says
// which it was.)
// An engine is up from its first clean-up till its worker's end - its
// heap meanwhile as at its last clean-up (one idle cleans up seldom) - or,
// its worker unknown, till just after its last. (The league's is put down
// with the page, one page at a time: noted ended once the next page's is
// up, if its page couldn't note it as it went.)
type Vm = {
	vm: string;
	role: string;
	first: number;
	last: number;
	until?: number;
	gcs: Gc[];
};
const nameVms = (all: Gc[], notes: Note[]): Vm[] => {
	const SLACK = 2000;
	const free = [...notes]
		.sort((a, b) => a.t - b.t)
		.map((n, i, sorted) => ({
			...n,
			end:
				n.end ??
				(n.shared
					? sorted.find((m, j) => j > i && m.shared && m.url === n.url)?.t
					: undefined),
		}));
	const vms: Vm[] = [];
	const now = new Map<string, { v: Vm; end?: number }>();
	for (const g of [...all].sort((a, b) => a.t - b.t)) {
		let cur = now.get(g.vm);
		if (cur?.end !== undefined && g.t > cur.end + SLACK) {
			cur = undefined;
		}
		if (!cur) {
			const v: Vm = { vm: g.vm, role: "?", first: g.t, last: g.t, gcs: [] };
			cur = { v };
			if (vms.length === 0) {
				v.role = "page";
			} else {
				let pick = -1;
				for (let i = 0; i < free.length; i++) {
					const n = free[i]!;
					if (n.t > g.t + 50) {
						break;
					}
					if (n.end === undefined || g.t <= n.end + SLACK) {
						pick = i;
					}
				}
				if (pick >= 0) {
					const n = free.splice(pick, 1)[0]!;
					v.role = roleOf(n);
					v.until = n.end ?? Infinity;
					cur.end = n.end;
				}
			}
			vms.push(v);
			now.set(g.vm, cur);
		}
		cur.v.gcs.push(g);
		cur.v.last = g.t;
	}
	return vms;
};

// WHAT THE 3D COUNTS IT HOLDS (court3d/held.ts): its "memory held" lines,
// each holder's MB.
type Held = { t: number; at: Record<string, number> };
const parseHeld = (runAt: number, lines: string[]): Held[] => {
	const out: Held[] = [];
	for (const line of lines) {
		const m = /^([+-][\d.]+)s memory held(?: at a new high)?: (.*)$/.exec(line);
		if (!m) {
			continue;
		}
		const at: Record<string, number> = {};
		for (const part of m[2]!.split(" · ")) {
			const p = /^([a-z][ a-z]*?) (\d+) MB/.exec(part);
			if (p) {
				at[p[1]!] = Number(p[2]);
			}
		}
		out.push({ t: runAt + Number(m[1]) * 1000, at });
	}
	return out;
};

type Run3d = { at: number; head: string; lines: string[] };
type Sample = { t: number; tab: number };
type Kept = {
	t0: number;
	gameAt: number;
	recapAt: number;
	endAt: number;
	cleanedAt?: number;
	samples: Sample[];
	gcs: Gc[];
	notes: Note[];
	runs: Run3d[];
	errors: string[];
};

// (The 3D's log: each run kept, the one now at its latest.)
const logOf = (page: Page): Promise<Run3d[]> =>
	page.evaluate(() => {
		type R = { at: number; head: string; lines: string[] };
		const all = JSON.parse(localStorage.getItem("court3dLog") ?? "[]") as R[];
		const now = JSON.parse(
			localStorage.getItem("court3dLogNow") ?? "null",
		) as R | null;
		if (now) {
			const i = all.findIndex((r) => r.at === now.at);
			if (i >= 0) {
				all[i] = now;
			} else {
				all.push(now);
			}
		}
		return all;
	});

// (A clean-up of all of the page's memory, asked of WebKit's inspector -
// what is still held after it is held, not garbage yet to go.)
const cleanUp = async (page: Page) => {
	const impl = (
		page as unknown as {
			_connection?: { toImpl?: (p: unknown) => unknown };
		}
	)._connection?.toImpl?.(page) as
		| { delegate?: { _session?: { send: (m: string) => Promise<unknown> } } }
		| undefined;
	await impl?.delegate?._session?.send("Heap.gc");
};

const run = async (): Promise<string> => {
	const gameSecs = Number(opt("game", "240"));
	const clips = Number(opt("clips", "6"));
	const outFile = opt("out", path.join(DIR, "run.json"));
	if (!existsSync(BASE)) {
		throw new Error(`no league at ${BASE}: run "budget.ts setup" first`);
	}
	hearGcs();
	const { webkit, phone } = await browser();
	const prof = path.join(DIR, "profile");
	rmSync(prof, { recursive: true, force: true });
	cpSync(BASE, prof, { recursive: true });
	const ctx: BrowserContext = await webkit.launchPersistentContext(prof, {
		...phone,
		env: { ...process.env, JSC_logGC: "1" },
	});
	const page = ctx.pages()[0] ?? (await ctx.newPage());
	const errors: string[] = [];
	page.on("pageerror", (e) => errors.push(`pageerror ${e.message}`));
	page.on("dialog", (d) => {
		void d.accept();
	});
	await page.addInitScript(NOTE_WORKERS);
	const t0 = Date.now();
	await page.goto(`${URL0}/`, { waitUntil: "domcontentloaded" });
	await page.evaluate(() => {
		localStorage.setItem("court3dMeter", "1");
		localStorage.removeItem("court3dLog");
		localStorage.removeItem("court3dLogNow");
		localStorage.removeItem("court3dThread");
	});
	const samples: Sample[] = [];
	let sampling = true;
	const sampler = (async () => {
		while (sampling) {
			samples.push({ t: Date.now(), tab: tabMb() });
			await sleep(2000);
		}
	})();
	const stamp = () => `${Math.round((Date.now() - t0) / 1000)} s`;

	// 1. A GAME WATCHED FROM THE TIP.
	await page.goto(`${URL0}/l/1/daily_schedule`, {
		waitUntil: "domcontentloaded",
	});
	await sleep(10_000);
	await clearNotes(page);
	await page
		.locator("button")
		.filter({ hasText: /watch/i })
		.first()
		.click({ force: true });
	const gameAt = Date.now();
	say(`${stamp()} a game watched`);
	let lastSay = 0;
	while (Date.now() - gameAt < gameSecs * 1000) {
		await sleep(2000);
		const s = (Date.now() - gameAt) / 1000;
		if (s - lastSay >= 20) {
			lastSay = s;
			say(`${stamp()} game +${Math.round(s)} s: tab ${Math.round(tabMb())} MB`);
		}
	}

	// 2. A NIGHT'S RECAP, GAME AFTER GAME ON ONE PAGE (the page Safari
	// reloaded on its fifth game, 12-15): the night asked for, at the length
	// asked (this device's own pick, as a phone has it).
	const recapAt = Date.now();
	await page.evaluate(
		(length) => {
			localStorage.setItem("nightlyRecapLength", length);
		},
		opt("length", "medium"),
	);
	await page.goto(`${URL0}/l/1/daily_schedule/${opt("night", "2026/2")}`, {
		waitUntil: "domcontentloaded",
	});
	await sleep(8000);
	await clearNotes(page);
	await page
		.getByRole("button", { name: /play the recap/i })
		.first()
		.click({ force: true });
	say(`${stamp()} the recap`);
	const recapGames = async () =>
		(await logOf(page).catch(() => [] as Run3d[])).filter(
			(r) => r.at >= recapAt,
		).length;
	const recapSecs = Number(opt("recap", "1200"));
	let had = 0;
	// (Till the game after the last asked for begins - the last played
	// through - or time's up.)
	while (Date.now() - recapAt < recapSecs * 1000) {
		await sleep(2000);
		const n = await recapGames();
		if (n !== had) {
			had = n;
			say(`${stamp()} recap game ${n}: tab ${Math.round(tabMb())} MB`);
		}
		if (n > clips) {
			break;
		}
	}
	const endAt = Date.now();
	// 3. WHAT IS STILL HELD once all of the page's memory is cleaned up
	// (the next "memory held" line, at most 10 s on).
	await cleanUp(page).catch(() => {});
	const cleanedAt = Date.now();
	await sleep(12_000);
	sampling = false;
	await sampler;
	const notes = await page.evaluate(
		() =>
			JSON.parse(sessionStorage.getItem("__budgetWorkers") ?? "[]") as Note[],
	);
	const runs = await logOf(page);
	await page.screenshot({ path: path.join(DIR, "last.png") }).catch(() => {});
	await ctx.close();
	const kept: Kept = {
		t0,
		gameAt,
		recapAt,
		endAt,
		cleanedAt,
		samples,
		gcs,
		notes,
		runs,
		errors,
	};
	writeFileSync(outFile, JSON.stringify(kept));
	say(`kept ${outFile}`);
	return outFile;
};

// HOW IT CAME OUT.
type Phase = "before" | "start" | "play" | "recap" | "after";
type Row = {
	holder: string;
	most: number;
	mostly: number;
	budget: number;
	where: string;
};
export const judge = (file: string) => {
	const r = JSON.parse(readFileSync(file, "utf8")) as Kept;
	const phaseAt = (t: number): Phase =>
		t < r.gameAt
			? "before"
			: t >= r.endAt
				? "after"
				: t >= r.recapAt
					? "recap"
					: t - r.gameAt < START_MS
						? "start"
						: "play";
	const vms = nameVms(r.gcs, r.notes);
	// An engine's heap at a moment: what it had grown to by its last
	// clean-up before then (its heap then, garbage and all).
	const heapAt = (roles: string[], t: number) => {
		let sum = 0;
		for (const v of vms) {
			if (
				!roles.includes(v.role) ||
				t < v.first ||
				t > Math.max(v.last + 2000, v.until ?? 0)
			) {
				continue;
			}
			let g: Gc | undefined;
			for (const x of v.gcs) {
				if (x.t > t) {
					break;
				}
				g = x;
			}
			sum += g ? Math.max(g.before, g.live) : 0;
		}
		return sum;
	};
	const held = r.runs
		.flatMap((run) => parseHeld(run.at, run.lines))
		.sort((a, b) => a.t - b.t);
	// (The 3D's count nearest before `t`, within a line's time.)
	const heldAt = (key: string, t: number) => {
		let v = 0;
		for (const h of held) {
			if (h.t > t) {
				break;
			}
			v = h.t >= t - 12_000 ? (h.at[key] ?? 0) : 0;
		}
		return v;
	};
	const tab = (t: number) => r.samples.find((s) => s.t >= t)?.tab ?? 0;
	const card = (t: number) => heldAt("card", t);
	const canv = (t: number) => heldAt("canvases", t);
	const pics = (t: number) => heldAt("pictures", t);
	const sound = (t: number) => heldAt("sound", t);
	const headsPage = (t: number) => heldAt("heads", t);
	const pageVm = (t: number) => heapAt(["page"], t);
	const builders = (t: number) => heapAt(["builder", "court"], t);
	const headsVm = (t: number) => heapAt(["heads"], t);
	const league = (t: number) => heapAt(["league", "other", "?"], t);
	// THE REST OF THE TAB: past every engine's heap, the pictures and the
	// sound - WebKit's own, and each engine's code. What the 3D adds to it
	// is its code: the rest less as it was on the page before the game
	// (its schedule, the league up; the last few seconds before Watch).
	// (Each engine's heap is known only at its clean-ups, so the rest is
	// taken at its least over three samples: not a heap not yet told.)
	const restAt = (t: number) =>
		tab(t) -
		pageVm(t) -
		builders(t) -
		headsVm(t) -
		league(t) -
		pics(t) -
		sound(t);
	const rest = (t: number) =>
		Math.min(restAt(t), restAt(t - 2000), restAt(t - 4000));
	const beforeTimes = r.samples
		.filter((x) => x.t >= r.gameAt - 6000 && x.t < r.gameAt)
		.map((x) => x.t);
	const restBefore = median(beforeTimes.map(rest));
	const tabBefore = median(beforeTimes.map(tab));
	const each: Record<Holder, (t: number) => number> = {
		builders,
		// (The page's own: its heap less what it counts held outside it.)
		pageJs: (t) => Math.max(0, pageVm(t) - card(t) - canv(t) - headsPage(t)),
		card,
		code: (t) => Math.max(0, rest(t) - restBefore),
		league,
		heads: (t) => headsVm(t) + headsPage(t),
		canvases: (t) => canv(t) + pics(t),
		sound,
	};
	const during: Phase[] = ["start", "play", "recap"];
	const where = (t: number) => {
		const ph = phaseAt(t);
		return `${ph} +${Math.round((t - (ph === "recap" ? r.recapAt : r.gameAt)) / 1000)} s`;
	};
	// Each at its most, and as it mostly was (the median). (Each holder
	// apart, not in the first seconds on a page just come to: the page's
	// heap still has the last page's in it, not cleaned up yet, which only
	// the whole tab's count can say.)
	const NEW_PAGE_MS = 10_000;
	const mostOf = (
		f: (t: number) => number,
		phases = during,
		newPage = false,
	) => {
		let m = 0;
		let at = 0;
		const all: number[] = [];
		for (const s of r.samples) {
			if (
				!phases.includes(phaseAt(s.t)) ||
				(!newPage && s.t >= r.recapAt && s.t < r.recapAt + NEW_PAGE_MS)
			) {
				continue;
			}
			const v = f(s.t);
			all.push(v);
			if (v > m) {
				m = v;
				at = s.t;
			}
		}
		return {
			most: Math.round(m),
			mostly: Math.round(median(all)),
			where: at ? where(at) : "",
		};
	};
	const rows: Row[] = (Object.keys(BUDGET) as Holder[]).map((h) => ({
		holder: h,
		budget: BUDGET[h],
		...mostOf(each[h]),
	}));
	rows.push(
		{
			holder: "tab at start",
			budget: TAB.start,
			...mostOf(tab, ["start"], true),
		},
		{
			holder: "tab in play",
			budget: TAB.play,
			...mostOf(tab, ["play", "recap"], true),
		},
	);
	// EACH RECAP GAME: the tab at its most, and the page's heap after its
	// last clean-up through all of it (what it really held) - growing game
	// to game, something is kept from one to the next.
	const pageGcs = vms.filter((v) => v.role === "page").flatMap((v) => v.gcs);
	const recap = r.runs
		.filter((x) => x.at >= r.recapAt)
		.map((x, k, all) => {
			const from = x.at;
			const to = all[k + 1]?.at ?? r.endAt;
			const tabs = r.samples
				.filter((s) => s.t >= from && s.t < to)
				.map((s) => s.tab);
			if (tabs.length < 5) {
				// (Begun as the run ended.)
				return undefined;
			}
			const tabMost = Math.max(...tabs);
			const full = pageGcs
				.filter((g) => g.t >= from && g.t < to && /Full/.test(g.kind))
				.at(-1);
			const last = held.filter((h) => h.t >= from && h.t < to).at(-1);
			return {
				game: k + 1,
				head: x.head.split(" · ")[0]!,
				tabMost: Math.round(tabMost),
				pageLive: full ? Math.round(full.live) : undefined,
				heads: last?.at.heads,
				canvases: last?.at.canvases,
				counted: last?.at.counted,
			};
		})
		.filter((x) => x !== undefined);
	// (After the clean-up asked for at the end.)
	const cleaned = r.cleanedAt;
	const after =
		cleaned === undefined
			? undefined
			: held.find((h) => h.t > cleaned + 500)?.at;
	const engines = vms.map((v) => ({
		role: v.role,
		from: Math.round((v.first - r.t0) / 1000),
		to: Math.round((v.last - r.t0) / 1000),
		most: Math.round(Math.max(...v.gcs.map((g) => g.before))),
		live: Math.round(Math.max(...v.gcs.map((g) => g.live))),
		cleanUps: v.gcs.length,
		fulls: v.gcs.filter((g) => /Full/.test(g.kind)).length,
	}));
	const over = rows.filter((x) => x.most > x.budget);
	const unnamed = vms.filter((v) => v.role === "?").length;
	return {
		rows,
		over,
		recap,
		after,
		engines,
		unnamed,
		before: { tab: Math.round(tabBefore), rest: Math.round(restBefore) },
		errors: r.errors,
	};
};

const report = (file: string): boolean => {
	const j = judge(file);
	const pad = (s: string | number | undefined, n: number) =>
		String(s ?? "-").padStart(n);
	say(
		`${"holder".padEnd(14)}${pad("most MB", 9)}${pad("mostly", 8)}${pad("budget", 8)}  where most`,
	);
	for (const x of j.rows) {
		say(
			`${x.holder.padEnd(14)}${pad(x.most, 9)}${pad(x.mostly, 8)}${pad(x.budget, 8)}  ${x.where}${x.most > x.budget ? "  OVER" : ""}`,
		);
	}
	say(
		`\nthe page before the game (its schedule, the league up): tab ${j.before.tab} MB, of it WebKit's own and the code ${j.before.rest} MB (taken off "code")`,
	);
	if (j.unnamed > 0) {
		say(
			`${j.unnamed} engine(s) not told apart from the workers noted: counted with the league`,
		);
	}
	say("\nrecap, game by game (MB):");
	say("  game  tab most  page live  heads  canvases  3D counted");
	for (const g of j.recap) {
		say(
			`  ${pad(g.game, 4)}  ${pad(g.tabMost, 8)}  ${pad(g.pageLive, 9)}  ${pad(g.heads, 5)}  ${pad(g.canvases, 8)}  ${pad(g.counted, 10)}  ${g.head}`,
		);
	}
	if (j.after) {
		say(
			`\nstill held after a clean-up through all of it (MB): ${Object.entries(
				j.after,
			)
				.map(([k, v]) => `${k} ${v}`)
				.join(", ")}`,
		);
	}
	say(
		"\nengines (s from launch; heap MB at most before a clean-up, live at most after one):",
	);
	for (const v of j.engines) {
		say(
			`  ${v.role.padEnd(8)} ${pad(v.from, 4)}-${pad(v.to, 4)} s  most ${pad(v.most, 5)}  live ${pad(v.live, 5)}  ${v.cleanUps} clean-ups (${v.fulls} full)`,
		);
	}
	if (j.errors.length > 0) {
		say(`\n${j.errors.slice(0, 5).join("\n")}`);
	}
	say(
		j.over.length > 0
			? `\nOVER BUDGET: ${j.over.map((x) => `${x.holder} ${x.most}/${x.budget}`).join(", ")}`
			: "\nwithin budget",
	);
	return j.over.length === 0;
};

mkdirSync(DIR, { recursive: true });
const what = args[0];
if (what === "setup") {
	await setup();
} else if (what === "run") {
	process.exitCode = report(await run()) ? 0 : 1;
} else if (what === "judge") {
	process.exitCode = report(args[1] ?? path.join(DIR, "run.json")) ? 0 : 1;
} else {
	say(
		"budget.ts setup | run [--game 240] [--clips 6] [--length medium] | judge [run.json]",
	);
}
