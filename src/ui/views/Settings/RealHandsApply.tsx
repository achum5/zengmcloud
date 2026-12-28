import { useEffect, useState } from "react";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// EVERY REAL PLAYER GIVEN HIS REAL SHOOTING HAND, when pressed (worker
// realHandsNow.ts). (Nothing asked first: a hand picked in Customize Player
// stays.) Only shown in a league with real players.
const RealHandsApply = ({ disabled }: { disabled: boolean }) => {
	const [listed, setListed] = useState(false);
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const any = await toWorker("main", "realHandsListed", undefined);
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
				title="Left or right, as each real player shoots in real life"
				onClick={async () => {
					setBusy(true);
					try {
						const done = await toWorker("main", "applyRealHandsNow", undefined);
						// (In a shared league the multiplayer guard can refuse it
						// before it runs, and says so itself.)
						if (done) {
							showNotification({
								type: "success",
								text: `Real shooting hands applied to ${done.players} players, ${done.lefties} of them left-handed.`,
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
				Apply Real Shooting Hands
			</button>
		</div>
	);
};

export default RealHandsApply;
