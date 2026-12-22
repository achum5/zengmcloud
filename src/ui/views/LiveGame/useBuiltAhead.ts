import { useEffect, useState } from "react";
import { isBuiltAhead, onBuiltAhead } from "./court3d/aheadAsk.ts";
import { buildFirstHere } from "./court3d/buildFirst.ts";

// WHETHER A GAME'S 3D PICTURE MAY COME UP, on the Live Games page (`asked`):
// at once on a computer, which plays while it builds; on a phone - which
// builds the whole of it before there's a picture - once it's built, which
// goes on meanwhile as on any page with no 3D up (court3d/ahead.ts).
// Anywhere else: at once.
//
// `beside`: those to be up in 3D with it (SideGames.tsx). None of them is built
// beside its picture, so a phone builds them before it, too - for so long.
const BESIDE_MS = 45_000;
export const useBuiltAhead = (
	asked: boolean,
	events: any[] | undefined,
	boxScore: any,
	beside: readonly number[] = [],
): boolean => {
	const [waits] = useState(
		() => __SPORT === "basketball" && asked && buildFirstHere() !== undefined,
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
