import { useMemo } from "react";
import useLocalStorageState from "use-local-storage-state";

const DEFAULT_LIST = window.screen.width < 992;

const useTradeOffersSwitch = () => {
	const [value, setValue] = useLocalStorageState<"table" | "list">(
		"tradeOffersOverride",
		{
			defaultValue: DEFAULT_LIST ? "list" : "table",
		},
	);

	// Only the offers the salary cap allows as they stand
	const [fitsCap, setFitsCap] = useLocalStorageState("tradeOffersFitCap", {
		defaultValue: false,
	});

	const toggle = useMemo(
		() => (
			<form className="mb-2 d-flex justify-content-end">
				<select
					className="form-select"
					style={{ width: 100 }}
					value={value}
					onChange={(event) => {
						const newValue = event.target.value;
						if (newValue === "list" || newValue === "table") {
							setValue(newValue);
						}
					}}
				>
					<option value="list">List</option>
					<option value="table">Table</option>
				</select>
			</form>
		),
		[setValue, value],
	);

	const capToggle = (
		<div className="form-check mb-2">
			<input
				className="form-check-input"
				type="checkbox"
				id="trade-offers-fit-cap"
				checked={fitsCap}
				onChange={() => {
					setFitsCap(!fitsCap);
				}}
			/>
			<label className="form-check-label" htmlFor="trade-offers-fit-cap">
				Fits the salary cap
			</label>
		</div>
	);

	return {
		capToggle,
		shown: <T extends { summary: { overCap: boolean } }>(offers: T[]) =>
			fitsCap ? offers.filter(({ summary }) => !summary.overCap) : offers,
		toggle,
		value,
	};
};

export default useTradeOffersSwitch;
