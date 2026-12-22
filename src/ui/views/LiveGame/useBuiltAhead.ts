import { useEffect, useState } from "react";
import { onBuiltAhead } from "./court3d/aheadAsk.ts";
import { buildFirstHere } from "./court3d/buildFirst.ts";

// WHETHER A GAME'S 3D PICTURE MAY COME UP, on the Live Games page (`asked`):
// at once on a computer, which plays while it builds; on a phone - which
// builds the whole of it before there's a picture - once it's built, which
// goes on meanwhile as on any page with no 3D up (court3d/ahead.ts).
// Anywhere else: at once.
export const useBuiltAhead = (
	asked: boolean,
	events: any[] | undefined,
	boxScore: any,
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
	return !waits || built;
};
