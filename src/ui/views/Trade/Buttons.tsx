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
	overCap,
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
	overCap: boolean;
	userName: string;
}) => {
	const { godMode } = useLocal(["godMode"]);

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
			{overCap ? (
				<div className="mb-2">
					<ActionButton
						variant="secondary"
						disabled={asking}
						processing={fitting}
						onClick={handleClickFit}
					>
						Make it fit the salary cap
					</ActionButton>
				</div>
			) : null}
			<div className="mb-2">
				<ActionButton
					type="submit"
					variant="secondary"
					disabled={numAssets === 0 || fitting}
					processing={asking}
					onClick={handleClickAsk}
				>
					{onlyPeople
						? `Make it fair for ${multiTeam ? "every team" : "both teams"}`
						: "What would make this deal work?"}
				</ActionButton>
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
