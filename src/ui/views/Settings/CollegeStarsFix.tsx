import { useEffect, useState } from "react";
import { confirm } from "../../util/confirm.tsx";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// THE STARS OF THE PLAYERS THE SCHOOLS STARTED WITH GIVEN AGAIN, when pressed
// (worker collegeLevel/starsRepair.ts), in a league whose schools arrived
// before 2026-12-09 with too many five-stars in every class. Only shown
// while the league needs it, so it's pressed once.
const CollegeStarsFix = ({ disabled }: { disabled: boolean }) => {
	const [needed, setNeeded] = useState(false);
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const now = await toWorker("main", "collegeStarsNeedFix", undefined);
			if (alive) {
				setNeeded(now);
			}
		})();
		return () => {
			alive = false;
		};
	}, []);

	if (__SPORT !== "basketball" || !needed) {
		return null;
	}

	return (
		<div className="d-inline-block me-2 mb-3">
			<button
				className="btn btn-secondary"
				disabled={disabled || busy}
				title="About 30 five-stars a class, for the classes at school when college arrived"
				onClick={async () => {
					const proceed = await confirm(
						"Give new recruit stars to every player who was at a school when college arrived?",
						{ okText: "Fix Recruit Stars" },
					);
					if (!proceed) {
						return;
					}
					setBusy(true);
					try {
						const fixed = await toWorker("main", "fixCollegeStars", undefined);
						// (A shared league's guard can refuse it - not the device in
						// charge of simming - and say so itself.)
						if (fixed === undefined) {
							return;
						}
						setNeeded(false);
						showNotification({
							type: "success",
							text: `Recruit stars fixed for ${fixed} ${fixed === 1 ? "player" : "players"}.`,
						});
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
				Fix Recruit Stars
			</button>
		</div>
	);
};

export default CollegeStarsFix;
