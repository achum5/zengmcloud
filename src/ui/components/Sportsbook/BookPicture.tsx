import { lazy, Suspense, useEffect, useState } from "react";
import { useLiveGame } from "../../hooks/useLiveGames.ts";
import { useLocal } from "../../util/local.ts";
import { useOverPage } from "../../util/pictureOver.ts";
import { useQuality } from "../../views/LiveGame/court3d/useQuality.ts";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { watchHere } from "../../util/watchedHere.ts";
import { setWatchedFirst } from "../../views/LiveGame/court3d/aheadAsk.ts";
import { coarseHere } from "../../views/LiveGame/court3d/here.ts";
import { ErrorBoundary } from "../ErrorBoundary.tsx";
import { PlayIcon } from "../LeagueHub/UpcomingCard.tsx";
import { PictureSpace } from "../pictureControls.tsx";
import { closeBook } from "./bookPopupStore.ts";

const OneGame = lazy(() => import("../../views/LiveGame/OneGame.tsx"));

// THE LIVE GAME BEING BET ON, IN 3D (the owner, 2026-12-23): over the slip,
// or on a narrow screen over it all. On a computer by itself, till it's told
// to stop; on a phone, for its battery and its memory, only when asked to.
// The score and the clock its picture is at are the ones the page and its
// prices go by (util/showLive.ts): neither knows more than the other.

const STOPPED_KEY = "sportsbookPictureStopped";
// A final stays up this long.
const LAST_MS = 8000;

export const useBookPicture = ({
	gid,
	overPage,
}: {
	gid: number;
	// In the pop-up, over a page that may have one up itself.
	overPage: boolean;
}) => {
	const { ownLiveSim } = useLocal(["ownLiveSim"]);
	const game = useLiveGame(gid);
	// (A league mate's own is watched along with them: on today's page.)
	const mates = game?.byName !== undefined;
	const isLive = __SPORT === "basketball" && !!game && !game.gameOver;

	// (Which it was asked for, or is over or can't be shown.)
	const [asked, setAsked] = useState<number | undefined>();
	const [gone, setGone] = useState<number | undefined>();
	const [stopped, setStopped] = useState(
		() => safeLocalStorage.getItem(STOPPED_KEY) !== null,
	);
	const { pages3d } = useQuality();
	const wanted = asked === gid || (!stopped && pages3d && !coarseHere());
	const starts = isLive && !mates && wanted && gone !== gid;
	const [upGid, setUpGid] = useState<number | undefined>();
	if (starts && upGid !== gid) {
		setUpGid(gid);
	}
	const up = upGid === gid && wanted && gone !== gid;
	useEffect(() => {
		if (up && !isLive) {
			const timer = setTimeout(() => {
				setUpGid(undefined);
			}, LAST_MS);
			return () => {
				clearTimeout(timer);
			};
		}
	}, [isLive, up]);
	useOverPage(overPage && up);

	const offered = isLive && !up && gone !== gid && !(mates && ownLiveSim);
	// (On a phone it's built before it's up: this one before any other.)
	const next = offered && !mates && coarseHere();
	useEffect(() => {
		if (next) {
			setWatchedFirst(gid);
			return () => {
				setWatchedFirst(undefined);
			};
		}
	}, [gid, next]);

	const start = () => {
		if (mates) {
			closeBook();
			watchHere(gid);
			return;
		}
		setAsked(gid);
		setStopped(false);
		safeLocalStorage.removeItem(STOPPED_KEY);
	};
	const stop = () => {
		setAsked(undefined);
		setUpGid(undefined);
		if (!coarseHere()) {
			setStopped(true);
			safeLocalStorage.setItem(STOPPED_KEY, "1");
		}
	};

	return {
		up,
		picture: up ? (
			<ErrorBoundary key={gid}>
				<Suspense fallback={<PictureSpace flush />}>
					<OneGame
						gid={gid}
						lead={
							<button
								type="button"
								className="btn btn-sm btn-light-bordered"
								title="Stop watching"
								aria-label="Stop watching"
								onClick={stop}
							>
								<span className="glyphicon glyphicon-remove" />
							</button>
						}
						onGone={() => {
							setGone(gid);
						}}
					/>
				</Suspense>
			</ErrorBoundary>
		) : offered ? (
			<button
				type="button"
				className="btn btn-primary w-100 hub-live-start"
				onClick={start}
			>
				<PlayIcon /> Watch live
			</button>
		) : undefined,
	};
};
