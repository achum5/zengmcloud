import { useEffect, useState } from "react";
import { confirm } from "../../util/confirm.tsx";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// GLOBAL SETTINGS' SCHOOL INFO PUT ON THIS LEAGUE'S SCHOOLS, when pressed
// (worker collegeLevel/schoolInfo.ts), like Apply Team Info. Only in a
// league with the college level whose schools the file lists.
const SchoolInfoApply = ({ disabled }: { disabled: boolean }) => {
	const [listed, setListed] = useState(0);
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const n = await toWorker("main", "schoolInfoListed", undefined);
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
				title="School and conference names, colors and logos from the college part of Team Info in Global Settings"
				onClick={async () => {
					const proceed = await confirm(
						"Replace this league's school and conference names, colors and logos (and rivalries and TV score bugs, if it has them) with School Info's?",
						{ okText: "Apply School Info" },
					);
					if (!proceed) {
						return;
					}
					setBusy(true);
					try {
						const { schools, conferences, rivalries, networks } =
							await toWorker("main", "applySchoolInfoNow", undefined);
						showNotification({
							type: "success",
							text: `School Info applied to ${schools} ${schools === 1 ? "school" : "schools"} and ${conferences} ${conferences === 1 ? "conference" : "conferences"}${rivalries > 0 ? `, ${rivalries} ${rivalries === 1 ? "rivalry" : "rivalries"}` : ""}${networks > 0 ? `, ${networks} TV ${networks === 1 ? "network" : "networks"}` : ""}.`,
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
				Apply School Info
			</button>
		</div>
	);
};

export default SchoolInfoApply;
