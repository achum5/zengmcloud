import { useEffect, useState } from "react";
import { PHASE } from "../../../common/constants.ts";
import { confirm } from "../../util/confirm.tsx";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// THE COLLEGE LEVEL TURNED ON IN THIS LEAGUE, when pressed (worker api
// turnOnCollegeLevel), as New League's College switch does for a new one: in
// a preseason the schools arrive at once and the school picker opens (coach
// one, or follow one); in the regular season too, with the college season
// so far simmed up to today; otherwise they arrive at the next preseason. It
// can't be turned off (Alex, 2026-12-07).
const CollegeTurnOn = ({ disabled }: { disabled: boolean }) => {
	const { college, collegeLevel, phase } = useLocal([
		"college",
		"collegeLevel",
		"phase",
	]);
	const [busy, setBusy] = useState(false);
	// Turned on, waiting for the next preseason.
	const [pending, setPending] = useState<boolean | undefined>();

	useEffect(() => {
		let alive = true;
		void (async () => {
			const now = await toWorker("main", "collegeLevelPendingNow", undefined);
			if (alive) {
				setPending(now);
			}
		})();
		return () => {
			alive = false;
		};
	}, [collegeLevel]);

	if (
		__SPORT !== "basketball" ||
		college ||
		collegeLevel ||
		pending === undefined
	) {
		return null;
	}

	if (pending) {
		return (
			<div className="d-inline-flex align-items-center me-2 mb-3 text-body-secondary">
				College starts next preseason
			</div>
		);
	}

	const now = phase === PHASE.PRESEASON;
	// The season under way: the college one plays up to today
	// (catchUpCollegeSeason).
	const catchUp =
		phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE;

	return (
		<div className="d-inline-block me-2 mb-3">
			<button
				className="btn btn-secondary"
				disabled={disabled || busy}
				onClick={async () => {
					const proceed = await confirm(
						now
							? "Turn on college in this league? It can't be turned off."
							: catchUp
								? "Turn on college in this league? Its season so far gets simmed up to today. It can't be turned off."
								: "Turn on college in this league? It starts next preseason and can't be turned off.",
						{ okText: "Turn On College" },
					);
					if (!proceed) {
						return;
					}
					setBusy(true);
					try {
						const result = await toWorker(
							"main",
							"turnOnCollegeLevel",
							undefined,
						);
						// (A shared league's guard can refuse it - not the device in
						// charge of simming - and say so itself.)
						if (!result) {
							return;
						}
						if (result.pending) {
							setPending(true);
							showNotification({
								type: "success",
								text: "College starts next preseason.",
							});
						} else if (result.schools > 0) {
							await realtimeUpdate(
								[],
								helpers.leagueUrl(["new_team", "college"]),
							);
						}
					} catch (error) {
						showNotification({
							type: "error",
							text: (error as Error).message,
						});
					} finally {
						setBusy(false);
					}
				}}
				type="button"
			>
				{busy && catchUp ? "Catching up college..." : "Turn On College"}
			</button>
		</div>
	);
};

export default CollegeTurnOn;
