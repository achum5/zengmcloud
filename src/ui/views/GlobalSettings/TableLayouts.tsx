import { GAME_ACRONYM } from "../../../common/constants.ts";
import {
	exportTableSettings,
	importTableSettings,
} from "../../components/DataTable/SettingsCache.ts";
import { downloadFile } from "../../util/downloadFile.ts";
import { helpers } from "../../util/helpers.ts";
import { showNotification } from "../../util/showNotification.ts";

// Every table's column order, hidden and sticky columns, sort and filters,
// and the rows per page, as a file to load on another device.
const TableLayouts = () => {
	return (
		<div className="col-sm-3 col-6 mb-3">
			<div
				className="form-label"
				title="Column order, hidden columns, sorting and rows per page of every table on this device"
			>
				Table Layouts
			</div>
			<div className="d-flex flex-wrap gap-2">
				<button
					type="button"
					className="btn btn-secondary"
					onClick={() => {
						const file = exportTableSettings();
						if (Object.keys(file.tables).length === 0) {
							showNotification({
								type: "info",
								text: "No tables have been changed on this device.",
							});
							return;
						}
						downloadFile(
							`${GAME_ACRONYM}_Table_Layouts.json`,
							JSON.stringify(file, null, 2),
							"application/json",
						);
					}}
				>
					Export
				</button>
				<label className="btn btn-secondary mb-0">
					Import
					<input
						type="file"
						accept=".json,application/json"
						hidden
						onChange={async (event) => {
							const file = event.target.files?.[0];
							event.target.value = "";
							if (!file) {
								return;
							}
							try {
								let json;
								try {
									// (Without the mark downloadFile puts first.)
									json = JSON.parse((await file.text()).replace(/^\ufeff/, ""));
								} catch {
									throw new Error("That is not a table layouts file.");
								}
								const count = importTableSettings(json);
								showNotification({
									type: "success",
									text: `Loaded layouts for ${count} ${helpers.plural("table", count)}.`,
								});
							} catch (error) {
								showNotification({
									type: "error",
									text: error.message,
								});
							}
						}}
					/>
				</label>
			</div>
		</div>
	);
};

export default TableLayouts;
