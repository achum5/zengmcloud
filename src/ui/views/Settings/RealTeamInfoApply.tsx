import { useEffect, useState } from "react";
import { confirm } from "../../util/confirm.tsx";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// GLOBAL SETTINGS' TEAM INFO PUT ON THIS LEAGUE, ONCE, when pressed (see
// worker realTeamInfoNow.ts): a league otherwise keeps what it was made with.
// Only in a league whose teams the file lists.
const RealTeamInfoApply = ({ disabled }: { disabled: boolean }) => {
	const [listed, setListed] = useState(0);
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const n = await toWorker("main", "realTeamInfoListed", undefined);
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
				title="Names, logos, colors, jerseys, courts and score bugs from Team Info in Global Settings, for every season and saved replay"
				onClick={async () => {
					const proceed = await confirm(
						"Replace this league's team names, logos, jerseys, courts and score bugs with Team Info's, for every season and saved replay?",
						{ okText: "Apply Team Info" },
					);
					if (!proceed) {
						return;
					}
					setBusy(true);
					try {
						const { teams, replays } = await toWorker(
							"main",
							"applyRealTeamInfoNow",
							undefined,
						);
						showNotification({
							type: "success",
							text: `Team Info applied to ${teams} ${teams === 1 ? "team" : "teams"}${
								replays > 0
									? ` and ${replays} ${replays === 1 ? "replay" : "replays"}`
									: ""
							}.`,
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
				Apply Team Info
			</button>
		</div>
	);
};

export default RealTeamInfoApply;
