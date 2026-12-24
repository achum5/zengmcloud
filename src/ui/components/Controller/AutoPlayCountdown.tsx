import { useEffect, useMemo, useRef, useState } from "react";
import { useLocal } from "../../util/local.ts";
import { helpers } from "../../util/helpers.ts";
import { autoPlayScheduler } from "../../util/autoPlayScheduler.ts";
import {
	autoPlayCountdownText,
	autoPlayCountdownVisible,
} from "../../util/autoPlayCountdownVisible.ts";
import {
	clockTickMs,
	nightWaitsFor,
	type LeagueClock,
} from "../../../common/leagueClock.ts";
import { roomNow } from "../../../common/roomClock.ts";
import type { ScheduleRule } from "../../../common/scheduleTime.ts";
import type { SyncedAutoPlay } from "../../../common/types.ts";
import { useAutoPlayTimerStore } from "../../util/autoPlayTimer.ts";

// (An older build in charge of simming sends none.)
const NO_RULES: ScheduleRule[] = [];

// Live countdown to the next scheduled auto-sim, shown in the header on EVERY
// device in the room. The simmer reads it straight from its own local scheduler
// (instant, always current); everyone else reads the small snapshot the simmer
// broadcasts (mpAutoPlay). Ticks off the room's time (common/roomClock.ts).
//
// On the real clock it's the league's own time instead ("8:42 PM ET"), or the
// time till its next day starts (common/leagueClock.ts) - or who a playoff
// night is waiting for.
//
// It stays up during a live game - knowing how long you have before the next
// auto-sim is exactly what you want while watching one - but on the SNAPSHOT it
// held when the playback began, the same arrangement the ticker uses and for the
// same reason. The scheduler keeps running while you watch, and it stops itself
// the moment the regular season is over: left live, the countdown would wink out
// mid-game and tell you that was the last one. A clock cannot spoil a game, but
// a clock DISAPPEARING can. It picks the real state back up when the game ends.
const AutoPlayCountdown = () => {
	const {
		lid,
		mpSyncActive,
		mpSyncIsHost,
		mpSyncServer,
		mpAutoPlay,
		mpClockOffset,
		mpPhaseReady,
		liveGameInProgress,
		teamInfoCache,
	} = useLocal([
		"lid",
		"mpSyncActive",
		"mpSyncIsHost",
		"mpSyncServer",
		"mpAutoPlay",
		"mpClockOffset",
		"mpPhaseReady",
		"liveGameInProgress",
		"teamInfoCache",
	]);
	const [now, setNow] = useState(() => roomNow());
	// (This device's clock put right by the room's, once it's known how far out
	// it is: by a fast one the next sim can look long gone, and with nothing on
	// screen there'd be nothing ticking to see that it isn't.)
	useEffect(() => {
		setNow(roomNow());
	}, [mpClockOffset]);

	// Keep this device's own scheduler loaded so the simmer runs (and broadcasts)
	// without opening the Auto Play page first, and so the simmer's countdown reads
	// live local state. No-op on non-simmer devices beyond loading their (idle) one.
	const [localNextRunAt, setLocalNextRunAt] = useState<number | undefined>(
		undefined,
	);
	const [localClock, setLocalClock] = useState<LeagueClock | undefined>(
		undefined,
	);
	const [localWaitsFor, setLocalWaitsFor] = useState<number[] | undefined>(
		undefined,
	);
	const [localRules, setLocalRules] = useState<ScheduleRule[]>([]);
	const [localEnabled, setLocalEnabled] = useState(false);
	useEffect(() => {
		if (typeof lid === "number") {
			autoPlayScheduler.loadForLeague(lid);
		}
		setLocalEnabled(autoPlayScheduler.settings.enabled);
		setLocalNextRunAt(autoPlayScheduler.state.nextRunAt);
		setLocalClock(autoPlayScheduler.state.clock);
		setLocalWaitsFor(autoPlayScheduler.state.waitsFor);
		setLocalRules(autoPlayScheduler.settings.rules);
		return autoPlayScheduler.subscribe((s, st) => {
			setLocalEnabled(s.enabled);
			setLocalNextRunAt(st.nextRunAt);
			setLocalClock(st.clock);
			setLocalWaitsFor(st.waitsFor);
			setLocalRules(s.rules);
		});
	}, [lid]);

	// Simmer: local scheduler is the source of truth. Everyone else: the broadcast.
	const isSimmer = mpSyncActive && mpSyncIsHost && !mpSyncServer;
	// (Being asked to ready up with a time limit, that is what it counts down.)
	const till = mpPhaseReady?.till;
	const room: Partial<SyncedAutoPlay> | undefined =
		till === undefined ? mpAutoPlay : { enabled: true, nextRunAt: till };
	const liveEnabled = isSimmer ? localEnabled : !!room?.enabled;
	const liveNextRunAt = isSimmer ? localNextRunAt : room?.nextRunAt;
	const liveClock = isSimmer ? localClock : room?.clock;
	const liveWaitsFor = isSimmer ? localWaitsFor : room?.waitsFor;
	const liveRules = isSimmer ? localRules : room?.scheduleRules;

	// WHILE THE ROOM IS BEING ASKED TO READY UP, THE CLOCK IS A LIE.
	//
	// A configured sim stop (a day stop, the trade deadline) becomes a ready-up
	// gate in a shared league, and the ordinary sim path REFUSES to cross it -
	// see getPendingSimStop in worker/core/sync/tradeDeadlineGate.ts. So the
	// timer can run down to zero, fire, and advance nothing until the last team
	// says it is done. Then, on a day with games, the ready-up goes away and
	// this clock comes back to play the day when it hits zero; the deadline and
	// an empty day are crossed by the ready-up evaluator at once (see
	// timerCrossesStop in worker/core/sync/draftReady.ts).
	//
	// Counting down to a sim that cannot happen is worse than showing nothing,
	// because it reads as "the league moves on in 18 minutes whether you are
	// ready or not". The scheduler is deliberately LEFT RUNNING underneath -
	// this only hides the display - so nothing has to be restarted by hand once
	// the gate opens.
	//
	// Exactly while PhaseReadyControl is up, which is the same condition, so the
	// two never disagree: ready button visible, clock hidden. (But where the
	// league goes on by itself once its time is up: that's no lie.)
	const gated = mpPhaseReady !== undefined && till === undefined;

	// Held across a live game rather than recomputed - see the note above. Note
	// nextRunAt is an absolute timestamp, so a held one keeps counting DOWN
	// correctly; it is only wrong if the schedule itself moved mid-playback.
	//
	// The gate is frozen WITH it, deliberately. A ready-up becomes visible the
	// instant the phase advances, which during a live game is before the
	// playback ends - so reading it live would wink the clock out mid-game,
	// which is the one thing the freeze exists to prevent.
	const frozen = useRef({
		enabled: liveEnabled,
		nextRunAt: liveNextRunAt,
		clock: liveClock,
		waitsFor: liveWaitsFor,
		rules: liveRules,
		gated,
		goesOn: till !== undefined,
	});
	const {
		enabled,
		nextRunAt,
		clock,
		waitsFor,
		rules,
		gated: gatedNow,
		goesOn,
	} = useMemo(() => {
		if (liveGameInProgress) {
			return frozen.current;
		}
		frozen.current = {
			enabled: liveEnabled,
			nextRunAt: liveNextRunAt,
			clock: liveClock,
			waitsFor: liveWaitsFor,
			rules: liveRules,
			gated,
			goesOn: till !== undefined,
		};
		return frozen.current;
	}, [
		liveEnabled,
		liveNextRunAt,
		liveClock,
		liveWaitsFor,
		liveRules,
		gated,
		till,
		liveGameInProgress,
	]);

	const active = autoPlayCountdownVisible({
		enabled,
		nextRunAt,
		waitsFor,
		gated: gatedNow,
		now,
	});
	const tickMs = clockTickMs(clock, now);
	useEffect(() => {
		if (!active) {
			return;
		}
		// Fresh on every start, so a clock coming back never opens on a stale now.
		setNow(roomNow());
		const id = setInterval(() => setNow(roomNow()), tickMs);
		return () => clearInterval(id);
	}, [active, tickMs]);

	// What's on screen, for the card it opens (LinkPreview/AutoPlayCard.tsx).
	useEffect(() => {
		useAutoPlayTimerStore.setState({
			timer:
				active && nextRunAt !== undefined
					? {
							now,
							nextRunAt,
							clock,
							rules: rules ?? NO_RULES,
							...(goesOn ? { goesOn } : {}),
							waiting: nightWaitsFor({ nextRunAt, waitsFor }, now),
						}
					: undefined,
		});
	}, [active, now, nextRunAt, clock, rules, waitsFor, goesOn]);
	useEffect(
		() => () => {
			useAutoPlayTimerStore.setState({ timer: undefined });
		},
		[],
	);

	// The undefined check is redundant with `active` at runtime; it is here
	// because the narrowing happens inside the helper, where TypeScript cannot
	// follow it to the text below.
	if (!active || nextRunAt === undefined) {
		return null;
	}
	const hours = Math.floor((nextRunAt - now) / 3_600_000);
	const text = autoPlayCountdownText({
		nextRunAt,
		clock,
		waitsFor,
		teamInfoCache,
		now,
	});
	const waiting = nightWaitsFor({ nextRunAt, waitsFor }, now) !== undefined;
	return (
		<>
			{/* (With the phase it stands after: see NavBar.) */}
			<span className={waiting ? "d-none d-sm-inline" : undefined}>
				{" · "}
			</span>
			<a
				className="auto-play-timer text-warning text-decoration-none"
				href={helpers.leagueUrl(["auto_play_schedule"])}
				title="Auto Play Scheduler"
			>
				{goesOn && hours > 0 ? (
					<>
						{hours}h
						{/* (A ready button beside it leaves a phone no more room.) */}
						<span className="d-none d-sm-inline pe-none">
							{` ${Math.floor(((nextRunAt - now) % 3_600_000) / 60_000)}m`}
						</span>
					</>
				) : text.endsWith(" ET") ? (
					<>
						{text.slice(0, -3)}
						{/* (No target of its own: it comes and goes, and a finger held
						on it would never be let go.) */}
						<span className="d-none d-sm-inline pe-none"> ET</span>
					</>
				) : (
					text
				)}
			</a>
		</>
	);
};

export default AutoPlayCountdown;
