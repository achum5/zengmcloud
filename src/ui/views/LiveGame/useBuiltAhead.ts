import { useEffect, useState } from "react";
import { isBuiltAhead, onBuiltAhead } from "./court3d/aheadAsk.ts";
import { buildFirstHere } from "./court3d/buildFirst.ts";
import { gamesAtOnce } from "./court3d/severalGames.ts";

// WHETHER A GAME'S 3D PICTURE MAY COME UP: at once, here as on a live game's
// own page - its court builds the part of it to start on, and the page is on
// the 2D one till that is up (court3d/buildFirst.ts, clockJoin.ts).
//
// But for a phone with several of them up at once on today's page (`asked`):
// none is built beside two pictures, so it waits till all of it is built, and
// so are those to be up with it (`beside`, SideGames.tsx) - for so long. That
// goes on meanwhile as on any page with no 3D up (court3d/ahead.ts).
const BESIDE_MS = 45_000;
export const useBuiltAhead = (
	asked: boolean,
	events: any[] | undefined,
	boxScore: any,
	beside: readonly number[] = [],
): boolean => {
	const [waits] = useState(
		() =>
			__SPORT === "basketball" &&
			asked &&
			buildFirstHere() !== undefined &&
			gamesAtOnce() > 1,
	);
	const [built, setBuilt] = useState(false);
	const gid: number | undefined = boxScore?.gid;
	useEffect(() => {
		if (!waits || built || !events || gid === undefined) {
			return;
		}
		let gone = false;
		const look = async () => {
			try {
				const { builtHere } = await import("./court3d/ahead.ts");
				if (!gone && (await builtHere(events, boxScore)) && !gone) {
					setBuilt(true);
				}
			} catch (error) {
				console.error("3D: whether a game is built", error);
			}
		};
		void look();
		const stop = onBuiltAhead((done) => {
			if (done === gid) {
				void look();
			}
		});
		return () => {
			gone = true;
			stop();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [waits, built, events, gid]);
	// (And up, it stays up, whichever are beside it later.)
	const [up, setUp] = useState(false);
	const besideKey = beside.join(",");
	useEffect(() => {
		if (!waits || !built || up) {
			return;
		}
		const look = () => {
			if (
				besideKey === "" ||
				besideKey.split(",").every((one) => isBuiltAhead(Number(one)))
			) {
				setUp(true);
			}
		};
		look();
		return onBuiltAhead(look);
	}, [besideKey, built, up, waits]);
	useEffect(() => {
		if (waits && built) {
			const timer = setTimeout(() => {
				setUp(true);
			}, BESIDE_MS);
			return () => {
				clearTimeout(timer);
			};
		}
	}, [built, waits]);
	return !waits || up;
};
