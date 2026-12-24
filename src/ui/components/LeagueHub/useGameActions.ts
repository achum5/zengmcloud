import { useEffect, useState } from "react";
import {
	autoSimsOwnGamesAt,
	decideOwnGameSim,
} from "../../../common/ownGameSim.ts";
import { roomNow } from "../../../common/roomClock.ts";
import { useLiveBroadcast } from "../../hooks/useLiveBroadcast.ts";
import { useWhosLive } from "../../hooks/useLiveGames.ts";
import { useLocal } from "../../util/local.ts";
import { toWorker } from "../../util/toWorker.ts";
import { useSimAuthorityLocked } from "../../util/useSimAuthorityLocked.ts";
import { watchLiveAction } from "../LiveGames.tsx";
import type { UpcomingCardActions } from "./UpcomingCard.tsx";

type ActionGame = {
	gid: number;
	live?: true;
	teams: [{ tid: number }, { tid: number }];
};

// WATCH OR SIM ONE OF TODAY'S GAMES, by the rules the worker enforces, so a
// button it would refuse is greyed out with the reason instead: the Daily
// Schedule's, and a playoff series' page's for its game today.
export const useGameActions = (ownGameSimCutoffSeconds: number) => {
	const mpLiveBroadcast = useLiveBroadcast();
	const {
		gameSimInProgress,
		ownLiveSim,
		mpAutoPlay,
		mpClockOffset,
		mpLiveOffer,
		mpLiveWatchable,
		mpOnlyWatches,
		mpSyncActive,
		mpSyncIsHost,
		mpSyncServer,
		mpSyncReady,
		mpSyncReconnecting,
		userTid,
	} = useLocal([
		"gameSimInProgress",
		"ownLiveSim",
		"mpAutoPlay",
		"mpClockOffset",
		"mpLiveOffer",
		"mpLiveWatchable",
		"mpOnlyWatches",
		"mpSyncActive",
		"mpSyncIsHost",
		"mpSyncServer",
		"mpSyncReady",
		"mpSyncReconnecting",
		"userTid",
	]);

	// The cutoff is a moving deadline, so the time has to advance on its own
	// rather than be read during render (which is impure, and would also freeze
	// the buttons in whatever state the last render happened to catch). Read
	// again when it gets there, not every second of the way: the whole page is
	// drawn each time - or when this device's clock is put right by the room's.
	const autoPlayNextRunAt = autoSimsOwnGamesAt(mpAutoPlay);
	const [now, setNow] = useState(() => roomNow());
	useEffect(() => {
		if (typeof autoPlayNextRunAt !== "number") {
			return;
		}
		let timer: ReturnType<typeof setTimeout> | undefined;
		const look = () => {
			const at = roomNow();
			setNow(at);
			const left = autoPlayNextRunAt - ownGameSimCutoffSeconds * 1000 - at;
			if (left > 0) {
				// (Looked at now and then on the way: a timer sleeps with the device.)
				timer = setTimeout(look, Math.min(left, 30_000));
			}
		};
		look();
		return () => {
			clearTimeout(timer);
		};
	}, [autoPlayNextRunAt, mpClockOffset, ownGameSimCutoffSeconds]);

	// The same policy the worker enforces, so a button that would be refused is
	// greyed out with the reason in its tooltip rather than offered and rejected.
	const ownGameSim = (isOwnGame: boolean) =>
		decideOwnGameSim({
			// (A commissioner's may be any game. The league's server plays what
			// it is asked for before whatever comes after it.)
			isOwnGame: (isOwnGame && !mpOnlyWatches) || mpSyncIsHost,
			isAuthority: !mpSyncActive || (mpSyncIsHost && !mpSyncServer),
			connectedAndReady:
				!mpSyncActive || (!!mpSyncReady && !mpSyncReconnecting),
			// Only a live sim of this device's own game (e.g. in another tab) -
			// the worker's own test (liveSimGid). Not liveGameInProgress: that is
			// also held while a league-mate's broadcast is watched or offered,
			// which greyed out your game for no reason you could see. Their
			// game and yours run side by side.
			simInFlight: !!ownLiveSim,
			msUntilAutoSim:
				typeof autoPlayNextRunAt === "number" && !mpSyncServer
					? autoPlayNextRunAt - now
					: undefined,
			cutoffSeconds: ownGameSimCutoffSeconds,
		});

	// A league-mate's live sim that is still running. The game itself has already
	// been simmed and synced - watching is only the animation - so the score
	// beside this badge is the real one. Someone who left the broadcast has
	// already opted into seeing results; this is just the way back in.
	const liveBroadcastGid =
		mpLiveBroadcast?.active && !mpLiveBroadcast.isBroadcaster
			? mpLiveBroadcast.gid
			: undefined;
	// The game a league-mate is simming live right now - watched here or not
	// (yet). Still upcoming here till their result lands, it is watched with
	// them: never played a second time on this device, at its own pace.
	const mateLive =
		liveBroadcastGid !== undefined
			? { gid: liveBroadcastGid, byName: mpLiveBroadcast?.byName }
			: (mpLiveWatchable ?? mpLiveOffer);

	// Every game being played live: LIVE, its score as it stands, Watch live.
	// One already played here reads as not played yet (the worker sends it as
	// `live`) till its final on the screen playing it.
	const whosLive = useWhosLive();
	const isLive = (game: { gid: number; live?: true }) =>
		!!game.live || whosLive.has(game.gid) || mateLive?.gid === game.gid;

	// Watch it live, with whoever is playing it.
	const liveAction = (gid: number) =>
		watchLiveAction(
			gid,
			whosLive.get(gid) ??
				(mateLive?.gid === gid ? mateLive.byName : undefined),
		);

	// Can't sim/watch games from here unless this device is in charge of simming.
	const { locked: simAuthorityLocked, reason: simAuthorityReason } =
		useSimAuthorityLocked();

	const isOwnGame = (game: ActionGame) =>
		game.teams[0].tid === userTid || game.teams[1].tid === userTid;

	// On a card of today's: watch it or sim it - only where this device can sim
	// it. (Someone else in charge of simming: your own team's game only.)
	const cardActions = (game: ActionGame): UpcomingCardActions | undefined => {
		const own = isOwnGame(game);
		if (isLive(game) || (simAuthorityLocked && (!own || mpOnlyWatches))) {
			return undefined;
		}
		const decision = ownGameSim(own);
		return {
			own,
			disabled: gameSimInProgress || (simAuthorityLocked && !decision.allow),
			title:
				simAuthorityLocked && !decision.allow ? decision.reason : undefined,
			onWatch: () => {
				toWorker("actions", "liveGame", game.gid);
			},
			onSim: () => {
				toWorker("actions", "simGame", game.gid);
			},
		};
	};

	return {
		cardActions,
		isLive,
		isOwnGame,
		liveAction,
		liveBroadcastGid,
		whosLive,
		ownGameSim,
		simAuthorityLocked,
		simAuthorityReason,
	};
};
