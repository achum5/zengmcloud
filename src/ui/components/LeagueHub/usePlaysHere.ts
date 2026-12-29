import { useEffect, useState } from "react";
import { useAnyOnClock } from "../../hooks/useLiveGames.ts";
import { local, useLocal } from "../../util/local.ts";
import { usePictureOver } from "../../util/pictureOver.ts";
import { useQuality } from "../../views/LiveGame/court3d/useQuality.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { toWorker } from "../../util/toWorker.ts";
import { watchHereUrl } from "../../util/watchedHere.ts";
import { coarseHere } from "../../views/LiveGame/court3d/here.ts";

// WHETHER TODAY'S PAGE PLAYS ITS LIVE GAMES (the owner, 2026-12-22): on a
// computer by itself, whenever one is on the league's clock - till it's told
// to stop, for that day. Not while this device is in a live game elsewhere (its
// own, or another tab's), nor asked about one. On a phone, for its battery and
// its memory, only when asked to (`watch`, the page's address).

const STOPPED_KEY = "liveGamesStopped";
const LOOK_MS = 1000;

export const usePlaysHere = ({
	college,
	day,
	season,
	tonight,
	watch,
}: {
	college: boolean;
	day: number;
	season: number;
	tonight: boolean;
	watch: boolean;
}) => {
	const { lid, mpLiveOffer, ownLiveSim } = useLocal([
		"lid",
		"mpLiveOffer",
		"ownLiveSim",
	]);
	const anyOnClock = useAnyOnClock(college);
	const today = `${lid}-${season}-${day}${college ? "-college" : ""}`;
	const [stopped, setStopped] = useState(() =>
		safeLocalStorage.getItem(STOPPED_KEY),
	);
	const [byFinger] = useState(coarseHere);
	// (One over the page, on a phone: room for that one alone.)
	const over = usePictureOver() && byFinger;
	const { pages3d } = useQuality();
	const itself =
		__SPORT === "basketball" &&
		pages3d &&
		tonight &&
		!byFinger &&
		stopped !== today;

	// (Undefined: not known yet.)
	const [free, setFree] = useState<boolean | undefined>();
	const started = free === true;
	const any = !ownLiveSim && !mpLiveOffer && anyOnClock;
	const asks = itself && !watch && any && !started;
	useEffect(() => {
		if (!asks) {
			return;
		}
		let gone = false;
		const look = async () => {
			if (document.visibilityState !== "visible") {
				return;
			}
			const is = await toWorker("main", "liveWatchFree", undefined);
			if (!gone) {
				setFree(is);
			}
		};
		void look();
		const interval = setInterval(look, LOOK_MS);
		return () => {
			gone = true;
			clearInterval(interval);
		};
	}, [asks]);
	useEffect(() => {
		if (!itself || ownLiveSim) {
			setFree(undefined);
		}
	}, [itself, ownLiveSim]);

	return {
		plays: tonight && !over && (watch || (itself && started)),
		// (It does, or is about to: its window's there.)
		opens:
			tonight &&
			!over &&
			(watch || (itself && (started || (any && free !== false)))),
		start: () => {
			setStopped(null);
			safeLocalStorage.removeItem(STOPPED_KEY);
			if (byFinger || free === false || local.getState().ownLiveSim) {
				void realtimeUpdate([], watchHereUrl(true, college));
			}
		},
		stop: () => {
			setStopped(today);
			safeLocalStorage.setItem(STOPPED_KEY, today);
			if (watch) {
				void realtimeUpdate([], watchHereUrl(false, college));
			}
		},
	};
};
