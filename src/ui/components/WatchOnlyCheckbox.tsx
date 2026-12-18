import { useId } from "react";
import { useLocal } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";

// The college side as if the players on this device's Watch List were all
// there is in college: its Daily Schedule, scores bar, ticker, leaders and
// Top 25 (worker collegeLevel/watchScope.ts). One switch for every page,
// remembered on this device.
export const WatchOnlyCheckbox = ({ className }: { className?: string }) => {
	const { collegeLevel, collegeWatchOnly } = useLocal([
		"collegeLevel",
		"collegeWatchOnly",
	]);
	const id = useId();
	if (!collegeLevel) {
		return null;
	}
	return (
		<div
			className={`form-check mb-0 text-nowrap ${className ?? ""}`}
			title="Show only the players on your Watch List, on every college page"
		>
			<input
				className="form-check-input"
				type="checkbox"
				id={id}
				checked={!!collegeWatchOnly}
				onChange={async (event) => {
					await toWorker("main", "setCollegeWatchOnly", event.target.checked);
				}}
			/>
			<label className="form-check-label" htmlFor={id}>
				Watch List only
			</label>
		</div>
	);
};
