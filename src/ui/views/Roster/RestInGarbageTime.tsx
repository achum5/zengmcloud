import { useId } from "react";
import { bySport } from "../../../common/sportFunctions.ts";
import { HelpPopover } from "../../components/HelpPopover.tsx";
import { usePicked } from "../../hooks/usePicked.ts";
import { toWorker } from "../../util/toWorker.ts";

// What resting players in garbage time means in each sport's game sim
const whatItDoes = bySport({
	baseball:
		"your top relievers will be saved for closer games, and other relievers may pitch longer stretches",
	basketball:
		"your starters and key reserves will play less, and the end of your bench will play more",
	football: "your backups will replace your starters",
	hockey: "your 3rd and 4th lines will play as much as your top lines",
});

// (compact: the refreshed look's, small, with the roster's other buttons -
// see RosterTools - and what it does in its tooltip.)
const RestInGarbageTime = ({
	t,
	compact,
}: {
	t: { tid: number; restInGarbageTime: boolean };
	compact?: boolean;
}) => {
	const id = useId();
	const [checked, pick] = usePicked(t.restInGarbageTime, (restInGarbageTime) =>
		toWorker("main", "updateRestInGarbageTime", {
			tid: t.tid,
			restInGarbageTime,
		}),
	);

	const toggle = (
		<div
			className="form-check form-switch mb-0"
			title={
				compact
					? `When the score is very lopsided late in a game, ${whatItDoes}.`
					: undefined
			}
		>
			<input
				className="form-check-input"
				type="checkbox"
				checked={checked}
				id={id}
				onChange={() => {
					pick(!checked);
				}}
			/>
			<label className="form-check-label" htmlFor={id}>
				{compact ? (
					<>
						<span className="d-md-none">Garbage time</span>
						<span className="d-none d-md-inline">Rest in garbage time</span>
					</>
				) : (
					"Rest players in garbage time"
				)}
			</label>
		</div>
	);

	if (compact) {
		return toggle;
	}

	return (
		<div className="d-flex align-items-center">
			{toggle}
			<HelpPopover className="ms-1" title="Garbage time">
				<p>
					When enabled and the score is very lopsided late in a game,{" "}
					{whatItDoes}.
				</p>
			</HelpPopover>
		</div>
	);
};

export default RestInGarbageTime;
