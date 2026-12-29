import { createNanoEvents } from "nanoevents";
import { PHASE } from "../../common/constants.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { local } from "./local.ts";
import { safeLocalStorage } from "./safeLocalStorage.ts";
import { toWorker } from "./toWorker.ts";
import {
	collegeAtOnce,
	newRule,
	nextFireForRule,
	pastDeadline,
	stopsAtPlayoffs,
	summarizeRule,
	type AutoPlayAmount,
	type ScheduleRule,
} from "../../common/scheduleTime.ts";
import {
	parseCourt3DSpeed,
	type Court3DSpeed,
} from "../../common/court3dSpeeds.ts";
import { roomNow } from "../../common/roomClock.ts";
import {
	hasPassedStop,
	type AutoPlayPreviewData,
} from "../../common/autoPlayPreview.ts";
import {
	clockBlockAt,
	goesAtOnce,
	planClock,
	type ClockDay,
	type ClockStep,
	type ClockTurn,
	type LeagueClock,
} from "../../common/leagueClock.ts";
import { pushSyncDebugEntry, registerCaptureExtra } from "./syncDebugStore.ts";
import {
	deferralRetryDelay,
	deferralSuperseded,
	type DeferredFire,
} from "./autoPlayDeferral.ts";

// Re-exported so existing imports (UI, etc.) keep working from one place.
export {
	describeAmount,
	newRule,
	nextFireForRule,
	summarizeRule,
} from "../../common/scheduleTime.ts";
export type {
	AutoPlayAmount,
	ScheduleRule,
} from "../../common/scheduleTime.ts";

// Scheduled auto-simmer. This is the in-browser ("Tier 1") host: a persistent,
// route-independent timer that fires normal Play Menu sims on a real clock
// schedule. It lives at module scope (not inside a React component) so it keeps
// running as you navigate around the app. AutoPlaySchedule just configures it.
//
// The schedule is a list of RULES. Each rule fires either at specific clock
// times, or every N minutes within a daily window, on chosen days of the week,
// simming its own amount. The scheduler always arms toward the earliest next
// fire across all rules, re-checking at least once a minute so it self-corrects
// after the tab sleeps or the clock jumps (DST, etc.).
//
// On the REAL CLOCK (every rule's mode "clock") each fire's stretch of time is
// one league day's, from half an hour before its first tip to midnight ET
// (common/leagueClock.ts): the day's
// games are simmed as the clock gets to their tips, and the fire is the day's
// end. The league's day and the clock decide what is due (planClock), every
// time it's looked at, so a tab that slept catches up on what it missed. The
// playoffs are played on it too, each night waiting for every user's own game.
//
// With or without it, the dates only college plays on can be simmed as they
// come, taking none of the schedule's time (ScheduleRule collegeAtOnce).

// Every way auto play can be told to stop on its own. All are optional and all
// are checked - whichever comes first wins.
export type AutoPlayStopConditions = {
	// Stop once the league has been simmed THROUGH this day (scoped to a season,
	// since day numbers restart each year). Set from the Upcoming-sims preview.
	// date: its night, on the NBA calendar, for saying so.
	stopAfter?: { season: number; day: number; date?: string };
	// Stop after this many more sims. Counts down as they run.
	stopAfterSims?: number;
	// Stop at a wall-clock time.
	stopAt?: number;
	// Stop when the current phase's schedule runs out, rather than rolling into
	// the next one.
	stopAtPhaseEnd?: boolean;
};

export type AutoPlaySettings = AutoPlayStopConditions & {
	enabled: boolean;
	rules: ScheduleRule[];
	// Pause (instead of silently doing nothing) when the league reaches a phase
	// that needs a human decision - draft, re-signing, etc.
	pauseAtPhaseBoundaries: boolean;
	// Best-effort screen wake lock so a dedicated always-on tab is less likely to
	// get throttled/suspended by the browser.
	keepAwake: boolean;
	// How many past sims to keep in the log.
	logLimit: number;
};

// One line of the run log: what a sim actually did, as opposed to what the
// schedule said it would do. Kept because "Sims run: 34" answers none of the
// questions you actually have when you come back to a tab that has been simming
// unattended overnight.
export type AutoPlayLogEntry = {
	at: number;
	amount: AutoPlayAmount;
	numDays: number;
	auto: boolean;
	// Where the league actually moved, read from the calendar either side of the
	// sim. Absent if the preview was unavailable.
	fromDay?: number;
	toDay?: number;
	fromDate?: string;
	toDate?: string;
	numGames?: number;
	season?: number;
	// Set instead of the day range when the sim threw.
	error?: string;
};

export type AutoPlayState = {
	running: boolean;
	nextRunAt: number | undefined;
	// On the real clock: the clock of the day on now, or of the next one.
	clock: LeagueClock | undefined;
	// A playoff night: the teams whose users have their own game still to play
	// (SyncedAutoPlay.waitsFor).
	waitsFor: number[] | undefined;
	// What the armed fire will do when it lands.
	nextAmount: AutoPlayAmount | undefined;
	nextNumDays: number;
	lastRunAt: number | undefined;
	runCount: number;
	pausedReason: string | undefined;
	// True when this tab holds the driver lock - i.e. it is the one that will
	// actually fire. Another tab holding it is the single most confusing
	// invisible state this thing has, so it is surfaced.
	isDriver: boolean;
	// Whether the screen wake lock is currently held.
	wakeLockHeld: boolean;
	log: AutoPlayLogEntry[];
};

const DEFAULT_LOG_LIMIT = 50;
// How many times a schedule snapshot that did not reach the room is sent again.
const PUBLISH_TRIES = 5;

// The shape of rule the page sets (see migrate).
export const simpleRule = ({ label, ...rule }: ScheduleRule): ScheduleRule => ({
	...rule,
	enabled: true,
	mode: rule.mode === "clock" ? "clock" : "every",
	amount: "day",
});

// The real clock is the whole schedule's or none of it. Basketball's only:
// tip times are the NBA's (common/tipTimes.ts).
export const isRealClock = (rules: readonly ScheduleRule[]) =>
	__SPORT === "basketball" && rules.some((rule) => rule.mode === "clock");

export const withRealClock = (
	rules: ScheduleRule[],
	on: boolean,
): ScheduleRule[] =>
	rules.map((rule) => ({ ...rule, mode: on ? "clock" : "every" }));

// How fast its games' 3D plays: the whole schedule's too.
export const clockSpeed = (rules: readonly ScheduleRule[]) =>
	parseCourt3DSpeed(rules.find((rule) => rule.mode === "clock")?.speed3d);

export const withCollegeAtOnce = (
	rules: ScheduleRule[],
	on: boolean,
): ScheduleRule[] =>
	rules.map(({ collegeAtOnce: _, ...rule }) =>
		on ? { ...rule, collegeAtOnce: true } : rule,
	);

export const withStopAtPlayoffs = (
	rules: ScheduleRule[],
	on: boolean,
): ScheduleRule[] =>
	rules.map(({ stopAtPlayoffs: _, ...rule }) =>
		on ? { ...rule, stopAtPlayoffs: true } : rule,
	);

const DEFAULT_SETTINGS = (): AutoPlaySettings => ({
	enabled: false,
	rules: [newRule()],
	pauseAtPhaseBoundaries: true,
	keepAwake: true,
	logLimit: DEFAULT_LOG_LIMIT,
});

// Phases where a plain "sim day/week/month" makes progress on its own. Anything
// else needs a human, so we pause there.
//
// The PLAYOFFS are deliberately NOT here, even though a sim day advances them
// perfectly well. An unattended timer marching through a postseason nobody
// asked to watch is the one place "it kept going" is a bug rather than the
// feature: the regular season is a grind worth automating, the playoffs are the
// part people actually want to be present for. Auto play therefore stops when
// the regular season ends, and someone re-enables it if they want the rest.
//
// On the REAL CLOCK they are what it is for: every game is there to be watched
// as it's played, and no night ends before each user has played their own game
// (leagueClock.ts ClockWaits), so nobody's postseason goes by without them.
// Unless the schedule is set to stop there (ScheduleRule stopAtPlayoffs).
const PLAYABLE_PHASES = new Set<number>([
	PHASE.REGULAR_SEASON,
	PHASE.AFTER_TRADE_DEADLINE,
	PHASE.FREE_AGENCY,
]);
const canPlay = (phase: number, rules: readonly ScheduleRule[]) =>
	PLAYABLE_PHASES.has(phase) ||
	(phase === PHASE.PLAYOFFS && isRealClock(rules) && !stopsAtPlayoffs(rules));
const SEASON_OVER = "Regular season over - auto play stopped.";

const phaseName = (phase: number) => {
	switch (phase) {
		case PHASE.PRESEASON:
			return "preseason";
		case PHASE.DRAFT_LOTTERY:
			return "the draft lottery";
		case PHASE.DRAFT:
			return "the draft";
		case PHASE.AFTER_DRAFT:
			return "after the draft";
		case PHASE.RESIGN_PLAYERS:
			return "re-signing players";
		case PHASE.FANTASY_DRAFT:
			return "a fantasy draft";
		case PHASE.EXPANSION_DRAFT:
			return "an expansion draft";
		default:
			return "this phase";
	}
};

// Re-check cadence while idly waiting, so long waits survive tab sleep / clock
// jumps and pick up config changes promptly.
const RECHECK_MS = 60_000;

// How often a HELD fire looks again at whether it can run yet (see
// autoPlayDeferral). Tighter than RECHECK_MS because the thing it is waiting on
// - a league-mate's result reaching this device - clears in seconds, and every
// one of those seconds is the room's sim running late.
const DEFER_RETRY_MS = 15_000;

const LIVE_GAME_ON_ITS_WAY =
	"Waiting for a league-mate's live game to reach this device — will sim as soon as it does.";

// How long after a try at what the real clock has due that didn't go (a sim in
// progress, a league mate's game on its way, a roster over the limit) it's
// tried again: each entry the wait after that many tries.
const CLOCK_RETRY_MS = [5000, 15_000, 30_000, 60_000, 120_000];

// What the real clock has due (planClock), for tick.
type ClockRun = {
	key: string;
	step: Exclude<ClockStep, { type: "wait" }>;
	clock: LeagueClock | undefined;
};

class AutoPlayScheduler {
	settings: AutoPlaySettings = DEFAULT_SETTINGS();

	state: AutoPlayState = {
		running: false,
		nextRunAt: undefined,
		clock: undefined,
		waitsFor: undefined,
		nextAmount: undefined,
		nextNumDays: 1,
		lastRunAt: undefined,
		runCount: 0,
		pausedReason: undefined,
		isDriver: false,
		wakeLockHeld: false,
		log: [],
	};

	private emitter = createNanoEvents<{
		change: (settings: AutoPlaySettings, state: AutoPlayState) => void;
	}>();

	private timeoutID: ReturnType<typeof setTimeout> | undefined;

	private lid: number | undefined;

	private wakeLock: any;

	private ticking = false;

	// What the currently-armed fire will sim when it lands.
	private nextFire: { amount: AutoPlayAmount; numDays: number } = {
		amount: "day",
		numDays: 1,
	};

	// A fire whose moment came while something was in the way, held for a retry
	// instead of thrown away. See autoPlayDeferral for what it is held against.
	private deferred:
		| DeferredFire<{ amount: AutoPlayAmount; numDays: number }>
		| undefined;

	// The real clock's day and its stretch of time (planClock), kept through a
	// reload: a day this device was away for the end of still gets it.
	private turn: ClockTurn | undefined;
	// Whether the armed timer is the real clock's, not a countdown's.
	private armedClock = false;
	// Goes up with every look at the clock, so an answer from the worker that
	// comes after another look (or a stop) is dropped.
	private clockLook = 0;
	private clockTry: { what: string; tries: number; nextAt: number } = {
		what: "",
		tries: 0,
		nextAt: 0,
	};

	// Single-driver election across tabs. Two tabs of the same browser share one
	// sim-authority identity (the Firebase anon uid persists across tabs), so
	// without this BOTH tabs' schedulers would fire a sim on the same tick and the
	// league would advance two days per tick instead of one. A per-league Web Lock
	// makes exactly one tab the driver; others hold a pending request and never
	// fire the AUTOMATIC sim (manual "run now" is exempt) until they take over.
	private isLeader = false;
	private driverLockRequested = false;
	private driverLockRelease: (() => void) | undefined;
	private driverLockAbort: AbortController | undefined;

	// Every reason auto play declines to fire used to live ONLY in
	// state.pausedReason, on a page nobody is looking at when the sims stop
	// overnight - so a sync log capture could never say why nothing happened.
	// These breadcrumbs put the decision in the shared capture, deduped so a
	// once-a-minute recheck of a steady state logs once, not forever.
	private lastBreadcrumb = "";

	private breadcrumb(event: string, payload: Record<string, unknown> = {}) {
		const key = `${event}:${JSON.stringify(payload)}`;
		if (key === this.lastBreadcrumb) {
			return;
		}
		this.lastBreadcrumb = key;
		pushSyncDebugEntry({ event, ...payload });
	}

	// A one-line summary of why auto play is or isn't about to sim, for the
	// capture header. Read by buildSyncLogCapture.
	describeForCapture(): string {
		const s = this.settings;
		const st = this.state;
		return [
			`autoPlay: enabled=${s.enabled}`,
			`running=${st.running}`,
			`driver=${st.isDriver}`,
			`rules=${s.rules.filter((r) => r.enabled).length}/${s.rules.length}`,
			`nextRunAt=${
				st.nextRunAt === undefined ? "—" : new Date(st.nextRunAt).toISOString()
			}`,
			`clock=${
				st.clock === undefined
					? "—"
					: `${new Date(st.clock.opensAt).toISOString()}/${new Date(st.clock.closesAt).toISOString()} from ${st.clock.fromEt}`
			}`,
			`lastRunAt=${
				st.lastRunAt === undefined ? "—" : new Date(st.lastRunAt).toISOString()
			}`,
			`runCount=${st.runCount}`,
			`paused=${st.pausedReason ?? "—"}`,
		].join(" ");
	}

	private storageKey(lid: number) {
		return `autoPlayScheduler-${lid}`;
	}

	// The log lives under its own key rather than in settings, so a reload of a
	// tab that simmed all night still shows what it did - which is the whole
	// reason the log exists.
	private logKey(lid: number) {
		return `autoPlayLog-${lid}`;
	}

	private turnKey(lid: number) {
		return `autoPlayClock-${lid}`;
	}

	private setTurn(turn: ClockTurn | undefined) {
		if (
			this.lid === undefined ||
			JSON.stringify(turn) === JSON.stringify(this.turn)
		) {
			return;
		}
		this.turn = turn;
		if (turn) {
			safeLocalStorage.setItem(this.turnKey(this.lid), JSON.stringify(turn));
		} else {
			safeLocalStorage.removeItem(this.turnKey(this.lid));
		}
	}

	private loadTurn(lid: number): ClockTurn | undefined {
		try {
			const raw = safeLocalStorage.getItem(this.turnKey(lid));
			const parsed = raw ? JSON.parse(raw) : undefined;
			return typeof parsed?.key === "string" ? parsed : undefined;
		} catch {
			return undefined;
		}
	}

	private persistLog() {
		if (this.lid === undefined) {
			return;
		}
		safeLocalStorage.setItem(
			this.logKey(this.lid),
			JSON.stringify(this.state.log),
		);
	}

	private loadLog(lid: number): AutoPlayLogEntry[] {
		try {
			const raw = safeLocalStorage.getItem(this.logKey(lid));
			const parsed = raw ? JSON.parse(raw) : undefined;
			return Array.isArray(parsed) ? parsed : [];
		} catch {
			return [];
		}
	}

	// Accept both the new (rules) shape and the legacy (intervalMinutes) one,
	// and boil either down to what the page sets: rules that each sim a day
	// every N minutes, on some days of the week, in a daily window, in all or
	// one part of the season. Older settings could also hold set-time rules,
	// switched-off rules, other sim lengths and stop conditions that the page
	// no longer shows, and a hidden setting must not keep steering the timer.
	private migrate(loaded: any): AutoPlaySettings {
		const base = DEFAULT_SETTINGS();
		let rules: ScheduleRule[] | undefined;
		if (loaded && Array.isArray(loaded.rules)) {
			rules = loaded.rules
				.map((r: any): ScheduleRule => ({ ...newRule(), ...r }))
				.filter((r: ScheduleRule) => r.enabled && r.mode !== "at")
				.map(simpleRule);
			rules = withRealClock(rules!, isRealClock(rules!));
		} else if (loaded && typeof loaded.intervalMinutes === "number") {
			rules = [{ ...newRule(), everyMinutes: loaded.intervalMinutes }];
		}
		if (!loaded || !rules) {
			return base;
		}
		return {
			...base,
			enabled: !!loaded.enabled,
			rules: rules.length > 0 ? rules : base.rules,
			logLimit: loaded.logLimit ?? DEFAULT_LOG_LIMIT,
		};
	}

	loadForLeague(lid: number) {
		if (this.lid === lid) {
			return;
		}
		this.haltTimer();
		this.lid = lid;

		let loaded: any = undefined;
		try {
			const raw = safeLocalStorage.getItem(this.storageKey(lid));
			if (raw) {
				loaded = JSON.parse(raw);
			}
		} catch {}

		this.settings = this.migrate(loaded);
		this.state.log = this.loadLog(lid);
		this.turn = this.loadTurn(lid);
		this.emit();

		if (this.settings.enabled) {
			// Keep the persisted intent, but only actually run once eligible.
			this.armTimer();
		}
	}

	// Connected and in charge of simming now, after not being: on with it,
	// rather than at the next look (up to RECHECK_MS away). (With auto play off
	// here, a day left held for another device's clock has nobody else to end
	// it.)
	nowEligible() {
		if (this.lid === undefined || !this.eligible()) {
			return;
		}
		if (!this.settings.enabled) {
			void this.endHeldDay();
		} else if (!this.state.running) {
			this.armTimer();
		}
	}

	// The time is another one now (common/roomClock.ts): the next sim is timed
	// by it.
	clockSet() {
		if (this.settings.enabled && this.state.running && !this.ticking) {
			this.armTimer();
		}
	}

	// Auto play advances the shared league, so it's only allowed when connected to
	// the cloud AND being in charge of simming. (The worker enforces sim authority too.)
	// A league with a server of its own has its auto play there (serverAutoPlay.ts).
	private eligible(): boolean {
		const s = local.getState();
		return s.mpSyncActive && s.mpSyncIsHost && !s.mpSyncServer;
	}

	subscribe(cb: (settings: AutoPlaySettings, state: AutoPlayState) => void) {
		return this.emitter.on("change", cb);
	}

	private emit() {
		this.emitter.emit("change", this.settings, this.state);
		this.publishToRoom();
	}

	// The last snapshot we broadcast, so we only send when it actually changes.
	private lastPublished = "";
	// Tries at a snapshot that did not reach the room (see publishToRoom).
	private publishRetries = 0;
	// True once we've broadcast as the simmer, so when we stop / lose sim control
	// we send exactly ONE "off" snapshot (and don't otherwise write the room while
	// idle, since only the simmer owns the shared schedule).
	private publishedAsSimmer = false;

	// Broadcast a small snapshot of the schedule to the room whenever it changes
	// (start / stop / edit / next-sim recomputed). The schedule itself lives
	// locally on the simmer; this is just a read-only mirror for the other devices,
	// which keep the last snapshot until the next one arrives. Only the simmer
	// writes; followers never do.
	private publishToRoom() {
		const simming = this.eligible() && this.settings.enabled;

		// While not the simmer, stay silent - except for the single "off" snapshot
		// right after we stop or hand off sim authority, so followers clear their view.
		if (!simming && !this.publishedAsSimmer) {
			return;
		}

		const enabledRules = this.settings.rules.filter((r) => r.enabled);
		const snapshot = simming
			? {
					enabled: true,
					nextRunAt: this.state.nextRunAt,
					...(this.state.clock ? { clock: this.state.clock } : {}),
					...(this.state.waitsFor ? { waitsFor: this.state.waitsFor } : {}),
					rules: enabledRules.map((r) => summarizeRule(r)),
					// The rules themselves, not just their descriptions, so the
					// devices that AREN'T simming can project the whole upcoming
					// schedule rather than being told only the next time. They
					// can't use their own rules for this - those are per-device
					// and are not the schedule that is actually running.
					scheduleRules: enabledRules,
					...(this.settings.stopAfter
						? {
								stopAfter: {
									season: this.settings.stopAfter.season,
									day: this.settings.stopAfter.day,
								},
							}
						: {}),
					...(this.settings.stopAfterSims !== undefined
						? { stopAfterSims: this.settings.stopAfterSims }
						: {}),
					...(this.settings.stopAt !== undefined
						? { stopAt: this.settings.stopAt }
						: {}),
				}
			: {
					enabled: false,
					nextRunAt: undefined,
					rules: [],
					scheduleRules: [],
				};

		const serialized = JSON.stringify(snapshot);
		if (serialized === this.lastPublished) {
			return;
		}
		const wasSimmer = this.publishedAsSimmer;
		this.lastPublished = serialized;
		this.publishedAsSimmer = simming;
		void (async () => {
			let sent = false;
			try {
				sent = await toWorker("main", "publishAutoPlayState", snapshot);
			} catch {}
			if (sent || this.lastPublished !== serialized) {
				this.publishRetries = 0;
				return;
			}
			// It never reached the room (offline, mid-reconnect), so send it again
			// rather than counting it as said. Taken as sent, an "off" that never
			// landed was never retried, and every other device counted down to a
			// sim that was not coming.
			this.lastPublished = "";
			this.publishedAsSimmer = wasSimmer || simming;
			if (this.publishRetries < PUBLISH_TRIES) {
				const delay = 5000 * 2 ** this.publishRetries;
				this.publishRetries += 1;
				setTimeout(() => this.publishToRoom(), delay);
			}
		})();
	}

	private persist() {
		if (this.lid === undefined) {
			return;
		}
		safeLocalStorage.setItem(
			this.storageKey(this.lid),
			JSON.stringify(this.settings),
		);
	}

	updateSettings(partial: Partial<AutoPlaySettings>) {
		const wasEnabled = this.settings.enabled;
		this.settings = { ...this.settings, ...partial };
		this.persist();

		if (this.settings.enabled && !wasEnabled) {
			this.start();
		} else if (!this.settings.enabled && wasEnabled) {
			this.stop("Turned off");
		} else if (this.settings.enabled) {
			this.armTimer();
		}
		this.emit();
	}

	// Replace the whole rules list (the editor's single source of truth).
	setRules(rules: ScheduleRule[]) {
		this.updateSettings({ rules });
	}

	setRealClock(on: boolean) {
		if (on === isRealClock(this.settings.rules)) {
			return;
		}
		this.setRules(withRealClock(this.settings.rules, on));
		if (!on) {
			this.setTurn(undefined);
			void this.endHeldDay();
		}
	}

	// (From the next tip on: a game under way keeps the one it tipped with.)
	setClockSpeed(speed3d: Court3DSpeed) {
		this.setRules(this.settings.rules.map((rule) => ({ ...rule, speed3d })));
	}

	setCollegeAtOnce(on: boolean) {
		this.setRules(withCollegeAtOnce(this.settings.rules, on));
	}

	setStopAtPlayoffs(on: boolean) {
		this.setRules(withStopAtPlayoffs(this.settings.rules, on));
	}

	// Off the real clock with a day's games all played: its end isn't coming
	// from the clock any more.
	private async endHeldDay() {
		if (!this.eligible()) {
			return;
		}
		try {
			const day = await this.fetchClockDay();
			// (A playoff night with a game still live ends with the next sim.)
			if (day?.due && !day.waits?.live) {
				await toWorker("playMenu", "closeDay", day.key);
			}
		} catch (error) {
			console.error("Could not end the held day", error);
		}
	}

	start() {
		if (!this.eligible()) {
			// Can't enable unless connected + this device is the simmer (the button
			// is also disabled in this state).
			this.state.pausedReason = "Connect and sim here to auto play.";
			this.emit();
			return;
		}
		this.settings.enabled = true;
		this.state.pausedReason = undefined;
		this.persist();
		this.armTimer();
		this.emit();
	}

	stop(reason?: string) {
		this.settings.enabled = false;
		this.state.pausedReason = reason;
		this.haltTimer();
		this.persist();
		this.emit();
		// Turning ITSELF off is the one outcome a user never sees coming, and
		// the sims simply stop overnight with no trace anywhere.
		pushSyncDebugEntry({ event: "autoPlay:stopped", reason });
		if (isRealClock(this.settings.rules)) {
			this.setTurn(undefined);
			void this.endHeldDay();
		}
	}

	private haltTimer() {
		this.state.running = false;
		this.state.nextRunAt = undefined;
		this.state.clock = undefined;
		this.state.waitsFor = undefined;
		this.clockLook += 1;
		// Turned off, or switching leagues: a fire held against the old schedule
		// must not survive into the new one.
		this.deferred = undefined;
		if (this.timeoutID !== undefined) {
			clearTimeout(this.timeoutID);
			this.timeoutID = undefined;
		}
		this.releaseWakeLock();
		// Stopped driving (turned off, or switching leagues) - give up leadership so
		// another eligible tab can take over.
		this.releaseDriverLock();
	}

	// Acquire the driver lock while this tab is a driver candidate (enabled +
	// eligible for the current league), release it otherwise. Called from the arm
	// and halt paths so leadership always tracks whether this tab wants to drive.
	private updateDriverLock() {
		const wantDrive =
			this.lid !== undefined && this.settings.enabled && this.eligible();
		if (wantDrive) {
			this.requestDriverLock(this.lid);
		} else {
			this.releaseDriverLock();
		}
	}

	private requestDriverLock(lid: number) {
		if (this.driverLockRequested) {
			return;
		}
		this.driverLockRequested = true;

		const lockManager: any = (globalThis as any).navigator?.locks;
		if (!lockManager?.request) {
			// No Web Locks API: assume this is the only driver (pre-existing behavior).
			this.isLeader = true;
			this.state.isDriver = true;
			return;
		}

		this.isLeader = false;
		this.state.isDriver = false;
		const abort = new AbortController();
		this.driverLockAbort = abort;
		// Blocking request: the FIRST tab to ask holds the lock and becomes the sole
		// driver; a second tab's request stays pending (so it never fires an auto
		// sim) until the holder closes or releases, then it takes over. Web Locks
		// auto-release when the holding tab is closed.
		lockManager
			.request(
				`autoPlayDriver-${lid}`,
				{ signal: abort.signal },
				() =>
					new Promise<void>((resolve) => {
						this.isLeader = true;
						this.state.isDriver = true;
						this.driverLockRelease = resolve;
						this.emit();
					}),
			)
			.catch(() => {
				// Aborted (we released / switched leagues) or an unexpected error. On a
				// real error - not our own abort - fall back to driving so auto play is
				// never silently wedged by the lock.
				if (!abort.signal.aborted) {
					this.isLeader = true;
					this.state.isDriver = true;
					this.emit();
				}
			});
	}

	private releaseDriverLock() {
		if (!this.driverLockRequested) {
			return;
		}
		this.driverLockRequested = false;
		this.isLeader = false;
		this.state.isDriver = false;
		if (this.driverLockRelease) {
			this.driverLockRelease();
			this.driverLockRelease = undefined;
		}
		if (this.driverLockAbort) {
			this.driverLockAbort.abort();
			this.driverLockAbort = undefined;
		}
	}

	// Past the deadline the rule's after-deadline interval takes over. Read
	// off the UI's phase, which the once-a-minute re-arm keeps up with.
	private afterDeadline() {
		return pastDeadline(local.getState().phase ?? PHASE.PRESEASON);
	}

	// Compute the earliest next fire across all rules, and remember its amount.
	private computeNext():
		| { at: number; amount: AutoPlayAmount; numDays: number }
		| undefined {
		const now = new Date(roomNow());
		const afterDeadline = this.afterDeadline();
		let best:
			| { at: number; amount: AutoPlayAmount; numDays: number }
			| undefined;
		for (const rule of this.settings.rules) {
			const at = nextFireForRule(rule, now, afterDeadline);
			if (at !== undefined && (best === undefined || at < best.at)) {
				best = { at, amount: rule.amount, numDays: rule.numDays };
			}
		}
		return best;
	}

	// Hold a fire whose moment came while something was in the way, so it runs as
	// soon as that clears rather than being lost until the next scheduled slot -
	// which, on a fixed-time rule, is tomorrow. See autoPlayDeferral.
	private hold(
		fire: { amount: AutoPlayAmount; numDays: number },
		why: string,
		{ reason }: { reason: string },
	) {
		// The FIRST hold fixes the handover moment. Recomputing it on every retry
		// would let a fire that is held across a scheduled slot keep pushing its
		// own deadline outwards and never let the schedule take over.
		if (this.deferred === undefined) {
			this.deferred = { fire, supersededAt: this.computeNext()?.at };
			this.breadcrumb("autoPlay:held", {
				why,
				amount: fire.amount,
				untilSuperseded: this.deferred.supersededAt,
			});
		}
		// armTimer FIRST: it clears pausedReason when it transitions the scheduler
		// back to running, which would wipe the reason set here. Same ordering as
		// the trade-deadline pause below, for the same reason.
		if (this.settings.enabled) {
			this.armTimer();
		}
		this.state.pausedReason = reason;
		this.emit();
	}

	// Arm a timer toward the next fire, capped so we re-evaluate at least once a
	// minute (self-correcting after sleep / clock changes / config edits).
	private armTimer() {
		if (this.timeoutID !== undefined) {
			clearTimeout(this.timeoutID);
		}
		this.armedClock = false;
		this.clockLook += 1;
		// Keep leadership in sync with whether this tab currently wants to drive.
		this.updateDriverLock();
		if (!this.settings.enabled) {
			return;
		}
		if (this.stopTimeReached()) {
			this.settings.stopAt = undefined;
			this.persist();
			this.stop("Reached the scheduled stop time.");
			return;
		}
		// Paused (still enabled) until we're connected + be in charge of simming. Re-check
		// so it resumes automatically once eligible (or pauses if sim authority moves).
		if (!this.eligible()) {
			this.state.running = false;
			this.state.nextRunAt = undefined;
			this.state.clock = undefined;
			this.state.waitsFor = undefined;
			this.state.pausedReason = "Waiting for cloud connection + sim control.";
			this.releaseWakeLock();
			this.emit();
			const s = local.getState();
			this.breadcrumb("autoPlay:paused", {
				why: "not-eligible",
				connected: !!s.mpSyncActive,
				inChargeOfSimming: !!s.mpSyncIsHost,
			});
			this.timeoutID = setTimeout(() => this.onTimer(), RECHECK_MS);
			return;
		}
		// (No clock is shown running to a sim that isn't coming.)
		const { phase } = local.getState();
		if (phase === PHASE.PLAYOFFS && !canPlay(phase, this.settings.rules)) {
			this.stop(SEASON_OVER);
			return;
		}
		if (!this.state.running) {
			this.state.running = true;
			this.state.pausedReason = undefined;
			this.requestWakeLock();
		}

		// A held fire owns the timer until it runs or the schedule overtakes it.
		if (this.deferred !== undefined) {
			if (deferralSuperseded(this.deferred, roomNow())) {
				// The next scheduled fire has come round, so it REPLACES the held one
				// rather than queueing behind it - the room sims the day it is due,
				// not two in a row catching up.
				this.breadcrumb("autoPlay:heldFireExpired", {
					amount: this.deferred.fire.amount,
				});
				this.deferred = undefined;
			} else {
				const delay = deferralRetryDelay(
					this.deferred,
					roomNow(),
					DEFER_RETRY_MS,
				);
				this.nextFire = this.deferred.fire;
				this.state.nextAmount = this.deferred.fire.amount;
				this.state.nextNumDays = this.deferred.fire.numDays;
				this.state.nextRunAt = roomNow() + delay;
				this.timeoutID = setTimeout(() => this.onTimer(), delay);
				this.emit();
				return;
			}
		}

		// (What a countdown does next hangs on the league's day too, if some of
		// them are simmed as they come.)
		if (
			isRealClock(this.settings.rules) ||
			collegeAtOnce(this.settings.rules)
		) {
			void this.armClock();
			return;
		}
		this.armCountdown();
	}

	private armCountdown() {
		this.state.clock = undefined;
		this.state.waitsFor = undefined;
		const next = this.computeNext();
		if (!next) {
			this.state.nextRunAt = undefined;
			this.state.pausedReason = "No active schedule rules.";
			this.emit();
			this.breadcrumb("autoPlay:paused", { why: "no-active-rules" });
			this.timeoutID = setTimeout(() => this.onTimer(), RECHECK_MS);
			return;
		}
		this.nextFire = { amount: next.amount, numDays: next.numDays };
		this.state.nextAmount = next.amount;
		this.state.nextNumDays = next.numDays;
		this.state.nextRunAt = next.at;
		const delay = Math.min(Math.max(0, next.at - roomNow()), RECHECK_MS);
		this.timeoutID = setTimeout(() => this.onTimer(), delay);
		this.emit();
	}

	// THE REAL CLOCK. Looks at the league's day and the time, runs what is due
	// (the games that have tipped, the day's end) and looks again, or sleeps
	// till the next tip.
	private async armClock() {
		const look = this.clockLook;
		const wait = (until: number) => {
			this.armedClock = true;
			this.timeoutID = setTimeout(
				() => this.onTimer(),
				Math.min(Math.max(0, until - roomNow()), RECHECK_MS),
			);
			this.emit();
		};
		// (Till the league's day is known: when the schedule ends it.)
		this.state.nextRunAt ??= this.computeNext()?.at;

		let day: ClockDay | undefined;
		let failed = false;
		try {
			day = await this.fetchClockDay();
		} catch (error) {
			console.error("Reading the league's day failed", error);
			failed = true;
		}
		if (look !== this.clockLook) {
			return;
		}
		if (!this.eligible()) {
			// (Which pauses it.)
			this.armTimer();
			return;
		}
		if (failed) {
			wait(roomNow() + DEFER_RETRY_MS);
			return;
		}
		const realClock = isRealClock(this.settings.rules);
		const atOnce = !!day && goesAtOnce(day, this.settings.rules);
		if (!day || (!realClock && !atOnce)) {
			// Free agency, the end of the season: days without games to tip. Or no
			// real clock.
			this.armCountdown();
			return;
		}

		const now = roomNow();
		const { turn, step, clock } = planClock({
			now,
			day,
			turn: this.turn,
			atOnce,
			blockAt: (at) =>
				clockBlockAt(this.settings.rules, at, this.afterDeadline()),
		});
		if (turn?.waiting && !this.turn?.waiting) {
			// A playoff night has got to its end with users' games to play: they
			// are told, once (nightWaitsNotify.ts).
			this.breadcrumb("autoPlay:waitsForUsers", { tids: day.waits?.tids });
			void toWorker("main", "notifyNightWaits", day.key);
		}
		this.setTurn(turn);
		this.nextFire = { amount: "day", numDays: 1 };
		this.state.nextAmount = "day";
		this.state.nextNumDays = 1;
		this.state.clock = realClock ? clock : undefined;
		this.state.nextRunAt = clock?.closesAt;
		this.state.waitsFor = day.waits?.tids;

		if (step.type === "wait") {
			if (clock === undefined && this.computeNext() === undefined) {
				this.state.pausedReason = "No active schedule rules.";
				this.breadcrumb("autoPlay:paused", { why: "no-active-rules" });
			}
			wait(
				Math.min(
					step.until ?? Infinity,
					// (The room can ready up any moment; so can the last of what a
					// playoff night waits for be over.)
					day.atStop || (day.waits && step.until === undefined)
						? now + DEFER_RETRY_MS
						: Infinity,
				),
			);
			return;
		}

		// Something is due. The same thing still due after a try at it waits a
		// little longer each time.
		const what = JSON.stringify([day.key, step, day.tips.length, day.due]);
		if (what !== this.clockTry.what) {
			this.clockTry = { what, tries: 0, nextAt: 0 };
		}
		if (now < this.clockTry.nextAt) {
			wait(this.clockTry.nextAt);
			return;
		}
		this.clockTry = {
			what,
			tries: this.clockTry.tries + 1,
			nextAt:
				now +
				CLOCK_RETRY_MS[
					Math.min(this.clockTry.tries, CLOCK_RETRY_MS.length - 1)
				]!,
		};
		this.emit();
		await this.tickOnItsOwn({ key: day.key, step, clock });
		if (look === this.clockLook && this.settings.enabled) {
			this.armTimer();
		}
	}

	private async fetchClockDay(): Promise<ClockDay | undefined> {
		return (await toWorker("main", "getClockDay", undefined)) as
			| ClockDay
			| undefined;
	}

	private async onTimer() {
		if (!this.settings.enabled) {
			return;
		}
		if (
			!this.armedClock &&
			this.state.nextRunAt !== undefined &&
			roomNow() >= this.state.nextRunAt - 250
		) {
			await this.tickOnItsOwn();
		}
		// Re-arm toward the next fire (unless a pause/stop turned us off).
		if (this.settings.enabled) {
			this.armTimer();
		}
	}

	// A turn of the schedule. Whatever goes wrong in one, the schedule goes on:
	// the timer for the next is only set once this is over.
	private async tickOnItsOwn(onClock?: ClockRun) {
		try {
			await this.tick(this.nextFire, { auto: true, onClock });
		} catch (error) {
			console.error("Auto play's turn failed", error);
			this.breadcrumb("autoPlay:turn-failed", { error: String(error) });
		}
	}

	// Run one sim immediately, independent of the schedule.
	async runNow(amount: AutoPlayAmount = "day", numDays = 1) {
		await this.tick({ amount, numDays });
	}

	private async tick(
		fire: { amount: AutoPlayAmount; numDays: number },
		{ auto = false, onClock }: { auto?: boolean; onClock?: ClockRun } = {},
	) {
		if (this.ticking) {
			this.breadcrumb("autoPlay:skipped", { why: "already-running" });
			return;
		}
		// Lost the connection or sim authority since we armed - skip; armTimer pauses.
		if (!this.eligible()) {
			this.breadcrumb("autoPlay:skipped", { why: "not-eligible" });
			return;
		}
		// Only the elected driver tab runs the AUTOMATIC schedule, so two open tabs
		// (which share one sim-authority identity) can't each fire and advance the
		// league two days per tick. A manual "run now" on this tab is exempt.
		if (auto && !this.isLeader) {
			// A second tab of the same league holds the lock. If THAT tab is
			// asleep or was left on a stale page, nothing sims and this is the
			// only trace of why.
			this.breadcrumb("autoPlay:skipped", { why: "another-tab-is-driving" });
			return;
		}
		const state = local.getState();
		if (state.gameSimInProgress) {
			this.breadcrumb("autoPlay:skipped", { why: "sim-already-in-progress" });
			return;
		}

		// A league-mate is part-way through their own game. That only stands in
		// our way while their game is still PENDING in this device's schedule: a
		// day claim overlapping a gid someone else has taken is refused WHOLE,
		// costing the room this tick. Once their result has landed here, the rest
		// of the day is a disjoint slice and there is nothing to wait for - which
		// is the usual case, because a game is published the moment it is simmed
		// while the playback everyone watches runs for minutes afterwards.
		//
		// This used to skip for the whole playback, so a watch party sitting over
		// a scheduled fire silently cost the room its sim for the night. See
		// liveSimBlocksDaySim.
		let leaveOut: number | undefined;
		if (state.mpLiveBroadcast?.active) {
			// On an error we do NOT hold: the day claim is the real fence, and a
			// refused claim merely costs this tick and says so, whereas holding on
			// a check that keeps failing would reproduce the very bug being fixed.
			let blocked = false;
			try {
				blocked = !!(await toWorker(
					"main",
					"liveSimBlocksDaySim",
					state.mpLiveBroadcast.gid,
				));
			} catch (error) {
				console.error(error);
			}
			if (blocked && onClock?.step.type === "tips") {
				// (The rest of the tips are a slice of their own.)
				leaveOut = state.mpLiveBroadcast.gid;
			} else if (blocked && onClock) {
				this.state.pausedReason = LIVE_GAME_ON_ITS_WAY;
				this.breadcrumb("autoPlay:held", { why: "live-sim-in-flight" });
				return;
			} else if (blocked) {
				this.hold(fire, "live-sim-in-flight", {
					reason: LIVE_GAME_ON_ITS_WAY,
				});
				return;
			}
		}

		// The eligibility check above says this device is connected and in charge;
		// it says nothing about whether its local league state can be trusted. A
		// device parked at a phantom phase by a bad replay passes every connection
		// check - and an unattended timer firing from that state sims the
		// corruption straight into the shared log for the whole room. The worker
		// refuses such a sim too; asking first means the scheduler PAUSES and
		// retries instead of burning its fire on a refusal (and instead of
		// stopping outright, since the device repairs itself and the schedule
		// should carry on the moment it has).
		if (state.mpSyncActive) {
			const safety = (await toWorker("main", "getAutoSimSafety", undefined)) as
				| { safe: true }
				| { safe: false; reason: string }
				| undefined;
			if (safety && !safety.safe) {
				if (this.settings.enabled) {
					this.armTimer();
				}
				this.state.pausedReason = safety.reason;
				this.emit();
				this.breadcrumb("autoPlay:paused", {
					why: "worker-refused",
					reason: safety.reason,
				});
				return;
			}
		}

		// Read the calendar BEFORE the phase gate, because the preview carries the
		// worker's own phase and that is the one the gate must trust. The worker's
		// playMenu happily sims playoff days when asked (its cap is
		// phase <= PLAYOFFS), so this gate is the only thing between an unattended
		// countdown and the postseason - and `state.phase` is a UI mirror that a
		// throttled background tab can hold stale right across the boundary. The
		// same read doubles as the "before" side of the run log.
		const before = await this.fetchPreview();
		const phase = before?.phase ?? state.phase;
		if (!canPlay(phase, this.settings.rules)) {
			if (phase === PHASE.PLAYOFFS) {
				// Stops UNCONDITIONALLY, whatever pauseAtPhaseBoundaries says -
				// see the note on PLAYABLE_PHASES.
				this.stop(SEASON_OVER);
			} else if (
				this.settings.enabled &&
				this.settings.pauseAtPhaseBoundaries
			) {
				this.stop(
					`Reached ${phaseName(phase)} - advance manually, then re-enable auto play.`,
				);
			} else {
				this.breadcrumb("autoPlay:skipped", {
					why: "phase-not-playable",
					phase,
				});
			}
			return;
		}

		// Past every gate: whatever was being held is running right now.
		this.deferred = undefined;

		this.ticking = true;

		// A sim stop is a decision - the trade deadline, or a day the league asked
		// to pause before - and an unattended timer is the worst thing to have make
		// it. The sim stops there on its own (see tradeDeadlineGate.ts), so firing
		// anyway would either accomplish nothing or - alone, where the next press
		// is what crosses it - cross with nobody watching. Stop here instead,
		// before the sim is asked to run.
		if (before?.upcomingDays[0]?.simStop) {
			this.ticking = false;
			const nextDay = before.upcomingDays[0]!;
			const stopLabel = nextDay.tradeDeadline
				? "Trade deadline"
				: nextDay.date !== undefined
					? formatGameDate(nextDay.date, "monthDay")
					: `Day ${nextDay.day}`;
			if (state.mpSyncActive) {
				// Shared league: the room crosses it by readying up, and auto play
				// should be waiting to carry on the moment it does - so this PAUSES
				// (stays enabled, keeps re-arming) rather than stopping.
				//
				// armTimer FIRST: it clears pausedReason when it transitions the
				// scheduler back to running, which would wipe the reason set here.
				if (this.settings.enabled) {
					this.armTimer();
				}
				this.state.pausedReason = `${stopLabel} - waiting for every team to ready up.`;
				this.emit();
				this.breadcrumb("autoPlay:paused", { why: "sim-stop" });
			} else {
				this.stop(
					`${stopLabel} reached - make your moves, then re-enable auto play.`,
				);
			}
			return;
		}

		// Every decline above is logged; this is the one line that says a fire
		// actually reached the worker, so a capture can tell "never fired" apart
		// from "fired and the sim did nothing".
		this.lastBreadcrumb = "";
		pushSyncDebugEntry({
			event: "autoPlay:fire",
			amount: fire.amount,
			numDays: fire.numDays,
			auto,
			...(onClock ? { day: onClock.key, step: onClock.step } : {}),
		});
		try {
			if (onClock?.step.type === "tips" && onClock.clock) {
				await toWorker("actions", "simTips", {
					key: onClock.key,
					through: onClock.step.through,
					clock: onClock.clock,
					speed3d: clockSpeed(this.settings.rules),
					leaveOut,
				});
			} else if (onClock) {
				await toWorker("playMenu", "closeDay", onClock.key);
			} else if (fire.amount === "days") {
				await toWorker(
					"playMenu",
					"days",
					Math.max(1, Math.round(fire.numDays)),
				);
			} else {
				await toWorker("playMenu", fire.amount, undefined);
			}
			this.state.lastRunAt = roomNow();
			this.state.pausedReason = undefined;
			if (onClock?.step.type === "tips") {
				// (The day isn't over: nothing to log or to stop at yet.)
				return;
			}
			this.state.runCount += 1;
		} catch (error) {
			console.error("Auto play sim failed", error);
			pushSyncDebugEntry({
				event: "autoPlay:sim-failed",
				error: error instanceof Error ? error.message : String(error),
			});
			this.appendLog({
				at: Date.now(),
				amount: fire.amount,
				numDays: fire.numDays,
				auto,
				error: error instanceof Error ? error.message : String(error),
			});
			this.stop("A sim failed - see console. Auto play stopped.");
			return;
		} finally {
			this.ticking = false;
		}

		const after = await this.fetchPreview();
		this.appendLog(this.describeRun(fire, auto, before, after));

		await this.maybeStop(after, auto);
	}

	private async fetchPreview(): Promise<AutoPlayPreviewData | undefined> {
		try {
			return (await toWorker(
				"main",
				"getAutoPlayPreview",
				undefined,
			)) as AutoPlayPreviewData;
		} catch (error) {
			console.error("Auto play preview failed", error);
			return undefined;
		}
	}

	// What the sim covered, from the calendar either side of it. The days it
	// actually played are the ones present before and gone after.
	private describeRun(
		fire: { amount: AutoPlayAmount; numDays: number },
		auto: boolean,
		before: AutoPlayPreviewData | undefined,
		after: AutoPlayPreviewData | undefined,
	): AutoPlayLogEntry {
		const entry: AutoPlayLogEntry = {
			at: Date.now(),
			amount: fire.amount,
			numDays: fire.numDays,
			auto,
			season: before?.season,
		};
		if (!before || before.upcomingDays.length === 0) {
			return entry;
		}
		const next =
			after && after.season === before.season
				? after.upcomingDays[0]
				: undefined;
		// (Up to the day still to come. A date only college plays on shares
		// the number of the pro day it comes before, ahead of it.)
		const nextIndex =
			next === undefined
				? -1
				: before.upcomingDays.findIndex(
						(d) =>
							d.day > next.day ||
							(d.day === next.day &&
								(!d.collegeOnly ||
									(!!next.collegeOnly && (d.date ?? "") >= (next.date ?? "")))),
					);
		const played =
			nextIndex === -1
				? before.upcomingDays
				: before.upcomingDays.slice(0, nextIndex);
		if (played.length === 0) {
			return entry;
		}
		entry.fromDay = played[0]!.day;
		entry.toDay = played.at(-1)!.day;
		if (played[0]!.date !== undefined && played.at(-1)!.date !== undefined) {
			entry.fromDate = played[0]!.date;
			entry.toDate = played.at(-1)!.date;
		}
		entry.numGames = played.reduce((sum, d) => sum + d.numGames, 0);
		return entry;
	}

	private appendLog(entry: AutoPlayLogEntry) {
		const limit = Math.max(1, this.settings.logLimit ?? DEFAULT_LOG_LIMIT);
		this.state.log = [entry, ...this.state.log].slice(0, limit);
		this.persistLog();
		this.emit();
	}

	clearLog() {
		this.state.log = [];
		this.persistLog();
		this.emit();
	}

	// Every stop condition, checked after each sim. Whichever trips first wins.
	private async maybeStop(
		preview: AutoPlayPreviewData | undefined,
		auto: boolean,
	) {
		if (!this.settings.enabled) {
			return;
		}

		// The sim that just ran crossed out of a playable phase. Catch it HERE,
		// on the fire that crossed it, rather than leaving it to the next tick's
		// gate - the next tick may be hours away, fired by a different tab, and
		// the fire it was armed with would sim playoff days. The regular-season
		// end stops a countdown unconditionally (see PLAYABLE_PHASES); other
		// boundaries honour pauseAtPhaseBoundaries as the pre-fire gate does.
		if (preview && !canPlay(preview.phase, this.settings.rules)) {
			if (preview.phase === PHASE.PLAYOFFS) {
				this.stop(SEASON_OVER);
				return;
			}
			if (this.settings.pauseAtPhaseBoundaries) {
				this.stop(
					`Reached ${phaseName(preview.phase)} - advance manually, then re-enable auto play.`,
				);
				return;
			}
		}

		const target = this.settings.stopAfter;
		if (
			target &&
			preview &&
			hasPassedStop(target, preview.season, preview.upcomingDays[0]?.day)
		) {
			this.settings.stopAfter = undefined;
			this.persist();
			this.stop(
				`Stopped after ${
					target.date !== undefined
						? formatGameDate(target.date, "monthDay")
						: `Day ${target.day}`
				}, as scheduled.`,
			);
			return;
		}

		// Counts SCHEDULED sims - a manual "sim day now" shouldn't burn one.
		if (auto && typeof this.settings.stopAfterSims === "number") {
			const left = this.settings.stopAfterSims - 1;
			this.settings.stopAfterSims = left > 0 ? left : undefined;
			this.persist();
			if (left <= 0) {
				this.stop("Ran the requested number of sims.");
				return;
			}
			this.emit();
		}

		if (
			this.settings.stopAtPhaseEnd &&
			preview &&
			preview.upcomingDays.length === 0
		) {
			this.stop("Reached the end of the phase, as scheduled.");
		}
	}

	// Time-based stop, checked while waiting rather than after a sim so it lands
	// on time even during a long gap between fires.
	private stopTimeReached(): boolean {
		return (
			typeof this.settings.stopAt === "number" &&
			roomNow() >= this.settings.stopAt
		);
	}

	private async requestWakeLock() {
		if (!this.settings.keepAwake) {
			return;
		}
		try {
			const wl = (navigator as any).wakeLock;
			if (wl?.request) {
				this.wakeLock = await wl.request("screen");
				this.state.wakeLockHeld = true;
				this.emit();
			}
		} catch {
			// Wake lock is best-effort; ignore failures.
		}
	}

	private releaseWakeLock() {
		try {
			this.wakeLock?.release?.();
		} catch {}
		this.wakeLock = undefined;
		this.state.wakeLockHeld = false;
	}
}

export const autoPlayScheduler = new AutoPlayScheduler();

local.subscribe((state, before) => {
	if (
		state.mpSyncActive !== before.mpSyncActive ||
		state.mpSyncIsHost !== before.mpSyncIsHost ||
		state.mpSyncServer !== before.mpSyncServer
	) {
		autoPlayScheduler.nowEligible();
	}
	if (state.mpClockOffset !== before.mpClockOffset) {
		autoPlayScheduler.clockSet();
	}
});

// Contribute the scheduler's state to every sync log capture, so a report of
// "auto play didn't sim" arrives with the answer attached.
registerCaptureExtra(() => autoPlayScheduler.describeForCapture());

// Re-acquire the wake lock when the tab becomes visible again (the browser drops
// it on tab switch / minimize).
if (typeof document !== "undefined") {
	document.addEventListener("visibilitychange", () => {
		if (
			document.visibilityState === "visible" &&
			autoPlayScheduler.state.running &&
			autoPlayScheduler.settings.keepAwake
		) {
			// @ts-expect-error - private best-effort re-acquire
			autoPlayScheduler.requestWakeLock();
		}
	});
}
