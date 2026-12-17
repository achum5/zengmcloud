import { useId } from "react";
import { bySport } from "../../../common/sportFunctions.ts";
import { HelpPopover } from "../../components/HelpPopover.tsx";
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

const RestInGarbageTime = ({
	t,
}: {
	t: { tid: number; restInGarbageTime: boolean };
}) => {
	const id = useId();

	return (
		<div className="d-flex align-items-center">
			<div className="form-check form-switch mb-0">
				<input
					className="form-check-input"
					type="checkbox"
					checked={t.restInGarbageTime}
					id={id}
					onChange={async () => {
						await toWorker("main", "updateRestInGarbageTime", {
							tid: t.tid,
							restInGarbageTime: !t.restInGarbageTime,
						});
					}}
				/>
				<label className="form-check-label" htmlFor={id}>
					Rest players in garbage time
				</label>
			</div>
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
