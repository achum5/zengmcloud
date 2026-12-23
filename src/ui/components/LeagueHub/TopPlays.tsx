import { useEffect, useState } from "react";
import type { HubPlay } from "../../../worker/views/dailyScheduleHub.ts";
import { toWorker } from "../../util/toWorker.ts";
import { PlayHost, PlayRow } from "./FrontPage.tsx";

// A FINISHED GAME'S BEST PLAYS, a row each, a tap from the 3D court: one of
// the views of its play-by-play (see AllPlays).

// (None once its plays are no longer kept, or till they are in.)
export const useTopPlays = (gid: number): HubPlay[] => {
	const [got, setGot] = useState<{ gid: number; plays: HubPlay[] }>();
	useEffect(() => {
		let live = true;
		(async () => {
			const plays = await toWorker("main", "getTopPlays", gid);
			if (live) {
				setGot({ gid, plays });
			}
		})();
		return () => {
			live = false;
		};
	}, [gid]);
	return got?.gid === gid ? got.plays : [];
};

export const TopPlays = ({
	plays,
	season,
}: {
	plays: HubPlay[];
	season: number;
}) => (
	<>
		<div className="gs-plays">
			{plays.map((p) => (
				<PlayRow key={p.i} play={p} season={season} />
			))}
		</div>
		<PlayHost />
	</>
);
