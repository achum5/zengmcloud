import { useEffect, useState } from "react";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// TEAM INFO'S REAL SHOES AND GEAR PUT ON EVERY PLAYER, when pressed (worker
// realGearNow.ts), like Apply Team Info but for its teams. (Nothing asked
// first: it takes nothing anyone picked away.) Only shown while Team Info
// lists any.
const RealGearApply = ({ disabled }: { disabled: boolean }) => {
	const [listed, setListed] = useState(false);
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const any = await toWorker("main", "realGearListed", undefined);
			if (alive) {
				setListed(any);
			}
		})();
		return () => {
			alive = false;
		};
	}, []);

	if (!listed) {
		return null;
	}

	return (
		<div className="d-inline-block me-2 mb-3">
			<button
				className="btn btn-secondary"
				disabled={disabled || busy}
				title="Real shoes and gear from Team Info on every player"
				onClick={async () => {
					setBusy(true);
					try {
						const players = await toWorker(
							"main",
							"applyRealGearNow",
							undefined,
						);
						// (In a shared league the multiplayer guard can refuse it
						// before it runs, and says so itself.)
						if (players) {
							showNotification({
								type: "success",
								text: `Real gear applied to ${players} players.`,
							});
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
				Apply Real Gear
			</button>
		</div>
	);
};

export default RealGearApply;
