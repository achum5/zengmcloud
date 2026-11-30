import { useEffect, useState } from "react";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { useLeagueRefresh } from "../util/leagueRefresh.ts";
import { useTeamDay } from "../views/LiveGame/court3d/teamDay/setting.ts";
import type { TeamDayShown } from "../../common/teamDay.ts";

// WHAT THE TEAM IS DOING TODAY, over each of its pages this season (Global
// Settings, "Team Day 3D", on this device): its line, "Flying to Denver · at
// Nuggets tomorrow" (see common/teamDay.ts). Asked again when the league
// moves on - not while a sim is running: it holds till the sim stops.
export const TeamDay = ({ tid }: { tid: number }) => {
	const on = useTeamDay();
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
	const refresh = useLeagueRefresh();
	const [shown, setShown] = useState<TeamDayShown>();
	useEffect(() => {
		if (!on || gameSimInProgress) {
			return;
		}
		let live = true;
		(async () => {
			try {
				const got = await toWorker("main", "getTeamDay", tid);
				if (live) {
					setShown(got);
				}
			} catch {
				// (Nothing to show.)
			}
		})();
		return () => {
			live = false;
		};
	}, [on, tid, refresh, gameSimInProgress]);

	if (!on || !shown || shown.day.tid !== tid) {
		return null;
	}
	return (
		<div className="team-day mb-3" data-kind={shown.day.kind}>
			<div className="team-day-caption">{shown.caption}</div>
		</div>
	);
};
