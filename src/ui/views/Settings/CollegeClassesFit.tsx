import { useEffect, useState } from "react";
import { confirm } from "../../util/confirm.tsx";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// THE COLLEGE CLASSES OF A REAL PLAYERS LEAGUE FITTED TO ITS REAL DRAFT
// CLASSES, when pressed (worker collegeLevel/classesFit.ts): made-up
// prospects who'd go in drafts the real classes fill made depth players, in
// classes made before 2026-12-15. Only shown while the league needs it, so
// it's pressed once.
const CollegeClassesFit = ({ disabled }: { disabled: boolean }) => {
	const [needed, setNeeded] = useState(false);
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const now = await toWorker("main", "collegeClassesNeedFit", undefined);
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
				title="Made-up college prospects stop stacking on top of the real draft classes"
				onClick={async () => {
					const proceed = await confirm(
						"Make the made-up college prospects who'd go in drafts the real classes already fill into depth players, as new classes are made now?",
						{ okText: "Fix College Classes" },
					);
					if (!proceed) {
						return;
					}
					setBusy(true);
					try {
						const fitted = await toWorker(
							"main",
							"fitCollegeClasses",
							undefined,
						);
						// (A shared league's guard can refuse it - not the device in
						// charge of simming - and say so itself.)
						if (fitted === undefined) {
							return;
						}
						setNeeded(false);
						showNotification({
							type: "success",
							text: `${fitted} made-up ${fitted === 1 ? "prospect" : "prospects"} made depth players.`,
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
				Fix College Classes
			</button>
		</div>
	);
};

export default CollegeClassesFit;
