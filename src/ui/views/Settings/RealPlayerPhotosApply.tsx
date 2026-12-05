import { useEffect, useState } from "react";
import { confirm } from "../../util/confirm.tsx";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// GLOBAL SETTINGS' PLAYER PHOTOS PUT ON THIS LEAGUE'S PLAYERS, when pressed
// (worker realPlayerPhotosNow.ts), like Apply Team Info. Only shown while
// Player Photos lists anyone.
const RealPlayerPhotosApply = ({ disabled }: { disabled: boolean }) => {
	const [listed, setListed] = useState(0);
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const n = await toWorker("main", "realPlayerPhotosListed", undefined);
			if (alive) {
				setListed(n);
			}
		})();
		return () => {
			alive = false;
		};
	}, []);

	if (listed === 0) {
		return null;
	}

	return (
		<div className="d-inline-block me-2 mb-3">
			<button
				className="btn btn-secondary"
				disabled={disabled || busy}
				title="Photos and faces from Player Photos in Global Settings"
				onClick={async () => {
					const proceed = await confirm(
						"Replace the photo or face of every player Player Photos lists?",
						{ okText: "Apply Player Photos" },
					);
					if (!proceed) {
						return;
					}
					setBusy(true);
					try {
						const players = await toWorker(
							"main",
							"applyRealPlayerPhotosNow",
							undefined,
						);
						showNotification({
							type: players > 0 ? "success" : "info",
							text:
								players > 0
									? `Player Photos applied to ${players} ${players === 1 ? "player" : "players"}.`
									: "No players in this league needed a change.",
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
				Apply Player Photos
			</button>
		</div>
	);
};

export default RealPlayerPhotosApply;
