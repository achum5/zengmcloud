import { Dropdown, SplitButton } from "react-bootstrap";
import useLocalStorageState from "use-local-storage-state";
import { ActionButton } from "../../components/ActionButton.tsx";
import { useLocal } from "../../util/local.ts";

export type TradeClearType = "all" | "other" | "user" | "keepUntradeable";

const Buttons = ({
	asking,
	enablePropose,
	fitting,
	forceTrade,
	handleClickAsk,
	handleClickClear,
	handleClickFit,
	handleClickForceTrade,
	handleClickPropose,
	multiTeam,
	numAssets,
	// The other team, or teams
	onlyPeople,
	otherName,
	userName,
}: {
	asking: boolean;
	enablePropose: boolean;
	fitting: boolean;
	forceTrade: boolean;
	handleClickAsk: () => void;
	handleClickClear: (
		type: "all" | "other" | "user" | "keepUntradeable",
	) => Promise<void>;
	handleClickFit: () => void;
	handleClickForceTrade: () => void;
	handleClickPropose: () => void;
	multiTeam: boolean;
	numAssets: number;
	// Every other team in it is another human GM's
	onlyPeople: boolean;
	otherName: string;
	userName: string;
}) => {
	const { godMode, salaryCapType } = useLocal(["godMode", "salaryCapType"]);

	const fitsCap = salaryCapType !== "none";
	const help = onlyPeople
		? `Make it fair for ${multiTeam ? "every team" : "both teams"}`
		: "What would make this deal work?";

	const [defaultType, setDefaultType] = useLocalStorageState<TradeClearType>(
		"trade-clear-type",
		{
			defaultValue: "all",
		},
	);

	const onClick = (type: TradeClearType) => async () => {
		setDefaultType(type);
		await handleClickClear(type);
	};

	return (
		<>
			{godMode ? (
				<div className="mb-2">
					<label className="god-mode god-mode-text mb-0">
						<input
							className="form-check-input me-1"
							type="checkbox"
							onChange={handleClickForceTrade}
							checked={forceTrade}
						/>
						Force Trade
					</label>
				</div>
			) : null}
			{/* As wide as the one button was: the $ is the right fifth of it */}
			<div className="btn-group mb-2">
				<ActionButton
					type="submit"
					variant="secondary"
					className={fitsCap ? "px-1 align-content-center" : undefined}
					style={fitsCap ? { fontSize: "0.875em" } : undefined}
					disabled={numAssets === 0 || fitting}
					processing={asking}
					onClick={handleClickAsk}
				>
					{help}
				</ActionButton>
				{fitsCap ? (
					<ActionButton
						variant="secondary"
						className="border-start px-0 flex-grow-0"
						style={{ width: "3.25em" }}
						disabled={numAssets === 0 || asking}
						processing={fitting}
						processingText=""
						onClick={handleClickFit}
						title={`${help.replace("?", "")} and fit the salary cap${onlyPeople ? "" : "?"}`}
					>
						$
					</ActionButton>
				) : null}
			</div>
			<div className="d-flex justify-content-center gap-2">
				<button
					type="submit"
					className="btn btn-primary"
					disabled={!enablePropose && !forceTrade}
					onClick={handleClickPropose}
				>
					Propose trade
				</button>
				<SplitButton
					variant="secondary"
					onClick={onClick(defaultType)}
					title="Clear"
					align="end"
				>
					<Dropdown.Item onClick={onClick("all")}>
						All{defaultType === "all" ? " (default)" : null}
					</Dropdown.Item>
					<Dropdown.Item onClick={onClick("other")}>
						{otherName} only{defaultType === "other" ? " (default)" : null}
					</Dropdown.Item>
					<Dropdown.Item onClick={onClick("user")}>
						{userName} only{defaultType === "user" ? " (default)" : null}
					</Dropdown.Item>
					<Dropdown.Item onClick={onClick("keepUntradeable")}>
						Keep untradeable
						{defaultType === "keepUntradeable" ? " (default)" : null}
					</Dropdown.Item>
				</SplitButton>
			</div>
		</>
	);
};

export default Buttons;
