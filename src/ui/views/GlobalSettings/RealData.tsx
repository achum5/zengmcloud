import type { ChangeEvent } from "react";
import { LoadFromURL } from "./LoadFromURL.tsx";

const RealData = ({
	handleChange,
	handleLoad,
	realTeamInfo,
	realPlayerPhotos,
	realSchoolInfo,
}: {
	handleChange: (
		name: string,
	) => (event: ChangeEvent<HTMLSelectElement | HTMLTextAreaElement>) => void;
	handleLoad: (
		name: "realTeamInfo" | "realPlayerPhotos" | "realSchoolInfo",
		json: string,
	) => void;
	realTeamInfo: string;
	realPlayerPhotos: string;
	// Undefined: not shown (no college league on this device).
	realSchoolInfo?: string;
}) => {
	return (
		<>
			<p>
				By default, leagues using real players do not include real team names,
				team logos, or player photos. If you would like to override the defaults
				for leagues with real players, you can do that here.
			</p>
			<p>
				<a href="https://basketball-gm.com/manual/customization/team-player-data-real/">
					For more info, see the manual.
				</a>
			</p>

			<div className="row mb-3">
				<div className="col-sm-6 col-12 mb-3">
					<label className="form-label" htmlFor="options-team-info">
						Team Info
					</label>
					<LoadFromURL
						label="Team Info"
						localStorageKey="realTeamInfoURL"
						onLoad={(json) => {
							handleLoad("realTeamInfo", json);
						}}
					/>
					<textarea
						id="options-team-info"
						className="form-control"
						onChange={handleChange("realTeamInfo")}
						value={realTeamInfo}
						rows={10}
					/>
					<div className="text-body-secondary mt-1">
						These settings will be applied for each new season in all of your
						"Real Players" and "Legends" leagues, including existing leagues.
					</div>
				</div>
				<div className="col-sm-6 col-12 mb-3">
					<label className="form-label" htmlFor="options-player-photos">
						Player Photos
					</label>
					<LoadFromURL
						label="Player Photos"
						localStorageKey="realPlayerPhotosURL"
						onLoad={(json) => {
							handleLoad("realPlayerPhotos", json);
						}}
					/>
					<textarea
						id="options-player-photos"
						className="form-control"
						onChange={handleChange("realPlayerPhotos")}
						value={realPlayerPhotos}
						rows={10}
					/>
					<div className="text-body-secondary mt-1">
						Used in any new "Real Players" or "Legends" league you create.
						Applied to an existing league with the Apply Player Photos button in
						its League Settings.
					</div>
				</div>
				{realSchoolInfo !== undefined ? (
					<div className="col-sm-6 col-12 mb-3">
						<label className="form-label" htmlFor="options-school-info">
							School Info
						</label>
						<LoadFromURL
							label="School Info"
							localStorageKey="realSchoolInfoURL"
							onLoad={(json) => {
								handleLoad("realSchoolInfo", json);
							}}
						/>
						<textarea
							id="options-school-info"
							className="form-control"
							onChange={handleChange("realSchoolInfo")}
							value={realSchoolInfo}
							rows={10}
						/>
						<div className="text-body-secondary mt-1">
							Applied with the Apply School Info button in a league's League
							Settings.
						</div>
					</div>
				) : null}
			</div>
		</>
	);
};

export default RealData;
