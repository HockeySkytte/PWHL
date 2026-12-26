use std::collections::{HashMap, HashSet};

use serde_json::Value;
use unicode_normalization::UnicodeNormalization;

use crate::clients::hockeytech::ScheduleGame;
use crate::domain::xg::XgModel;
use crate::domain::zones::ZoneClassifier;

const LINEUPS_HEADERS: [&str; 12] = [
    "Number",
    "Name",
    "Line",
    "Venue",
    "Team",
    "Team Color",
    "Game ID",
    "Date",
    "Competition",
    "Season",
    "State",
    "TOI",
];

const PBP_HEADERS: [&str; 34] = [
    "id",
    "timestamp",
    "event",
    "team",
    "venue",
    "team_home",
    "team_away",
    "period",
    "perspective",
    "strength",
    "p1_no",
    "p1_name",
    "p2_no",
    "p2_name",
    "p3_no",
    "p3_name",
    "g_no",
    "goalie_name",
    "home_line",
    "home_players",
    "home_players_names",
    "away_line",
    "away_players",
    "away_players_names",
    "x",
    "y",
    "xG",
    "ScoreState",
    "BoxID",
    "game_id",
    "game_date",
    "competition",
    "season",
    "state",
];

/// Port of `export_utils.py::generate_lineups_csv` (12 columns, LF line endings).
pub fn generate_lineups_csv(
    game: &ScheduleGame,
    summary: &Value,
    team_color_by_name: &HashMap<String, String>,
    team_color_by_id: &HashMap<String, String>,
) -> String {
    let mut wtr = csv::WriterBuilder::new()
        .terminator(csv::Terminator::Any(b'\n'))
        .from_writer(Vec::with_capacity(4096));

    let _ = wtr.write_record(LINEUPS_HEADERS);

    let game_id = game.game_id.as_str();
    let game_date = normalize_game_date(&game.date, &game.full_date);
    let season_year = game.season_year.as_str();
    let season_state = game.season_state.as_str();

    let mut add_players = |team_key: &str, is_home: bool| {
        let team = summary.get(team_key).and_then(Value::as_object);
        let fallback_team_name = team
            .and_then(|t| t.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let sched_name = if is_home {
            game.home_team.as_str()
        } else {
            game.away_team.as_str()
        };
        let team_name = if !sched_name.is_empty() {
            sched_name
        } else {
            fallback_team_name
        };
        let tid = if is_home {
            game.home_team_id.as_str()
        } else {
            game.away_team_id.as_str()
        };
        let team_color = resolve_team_color(team_name, tid, team_color_by_name, team_color_by_id);

        let Some(team_obj) = team else { return };
        for grp in ["goalies", "skaters"] {
            let Some(players) = team_obj.get(grp).and_then(Value::as_array) else {
                continue;
            };
            for p in players {
                let info = p.get("info");
                let stats = p.get("stats");
                let number = first_non_empty_str(&[
                    info.and_then(|i| i.get("jerseyNumber")),
                    p.get("jersey"),
                ]);
                let first = val_to_str(info.and_then(|i| i.get("firstName")));
                let last = val_to_str(info.and_then(|i| i.get("lastName")));
                let combined = format!("{first} {last}").trim().to_string();
                let name = if !combined.is_empty() {
                    combined
                } else {
                    val_to_str(p.get("name"))
                };
                let line = first_non_empty_str(&[
                    info.and_then(|i| i.get("position")),
                    p.get("position"),
                ]);
                let venue = if is_home { "Home" } else { "Away" };
                let toi_val = stats
                    .and_then(|s| s.get("timeOnIce").or_else(|| s.get("toi")))
                    .and_then(toi_to_seconds)
                    .map(|s| s.to_string())
                    .unwrap_or_default();

                let _ = wtr.write_record([
                    number.as_str(),
                    name.as_str(),
                    line.as_str(),
                    venue,
                    team_name,
                    team_color.as_str(),
                    game_id,
                    game_date.as_str(),
                    "PWHL",
                    season_year,
                    season_state,
                    toi_val.as_str(),
                ]);
            }
        }
    };

    add_players("homeTeam", true);
    add_players("visitingTeam", false);

    String::from_utf8(wtr.into_inner().unwrap_or_default()).unwrap_or_default()
}

/// Port of `export_utils.py::generate_pbp_csv` (34 columns, LF line endings).
pub fn generate_pbp_csv(
    game: &ScheduleGame,
    pbp: &[Value],
    summary: Option<&Value>,
    code_to_name: &HashMap<String, String>,
    _name_to_code: &HashMap<String, String>,
) -> String {
    let mut wtr = csv::WriterBuilder::new()
        .terminator(csv::Terminator::Any(b'\n'))
        .from_writer(Vec::with_capacity(32 * 1024));

    let _ = wtr.write_record(PBP_HEADERS);

    let game_id = game.game_id.as_str();
    let game_date = normalize_game_date(&game.date, &game.full_date);
    let (home_id, away_id) = get_team_ids(game);

    // Build lineup index for player -> team resolution
    let lineup_index = LineupIndex::from_summary(summary, &home_id, &away_id);

    // Collect mapping from numeric team id -> team abbreviation
    let mut id_to_abbr: HashMap<String, String> = HashMap::new();
    for ev in pbp {
        if let Some(d0) = ev.get("details").and_then(Value::as_object) {
            for key in ["team", "againstTeam"] {
                if let Some(t) = d0.get(key).and_then(Value::as_object) {
                    let tid = val_to_str(t.get("id")).trim().to_string();
                    let ab = val_to_str(t.get("abbreviation")).trim().to_string();
                    if !tid.is_empty() && !ab.is_empty() {
                        id_to_abbr.insert(tid, ab);
                    }
                }
            }
        }
    }

    // Group raw events by `period_id|time` key for shot+goal merging
    let mut events_by_key: HashMap<String, Vec<usize>> = HashMap::new();
    for (idx, ev) in pbp.iter().enumerate() {
        events_by_key.entry(key_for(ev)).or_default().push(idx);
    }

    let mut consumed: HashSet<usize> = HashSet::new();
    let mut final_events: Vec<FinalEvent> = Vec::with_capacity(pbp.len());

    for (idx, ev) in pbp.iter().enumerate() {
        if consumed.contains(&idx) {
            continue;
        }
        let etype = val_to_str(ev.get("event")).to_lowercase();
        if matches!(
            etype.as_str(),
            "goalie_change" | "goalie-change" | "hit" | "faceoff"
        ) {
            continue;
        }
        let d = ev.get("details");
        let key = key_for(ev);

        if etype == "goal" {
            let goal_team_id = val_to_str(d.and_then(|x| x.get("team")).and_then(|t| t.get("id")));
            let mut shot_idx: Option<usize> = None;
            if let Some(cands) = events_by_key.get(&key) {
                for &ci in cands {
                    let cand = &pbp[ci];
                    if val_to_str(cand.get("event")).to_lowercase() != "shot" {
                        continue;
                    }
                    let cd = cand.get("details");
                    if val_to_str(cd.and_then(|x| x.get("shooterTeamId"))) == goal_team_id {
                        shot_idx = Some(ci);
                        break;
                    }
                }
            }
            if let Some(si) = shot_idx {
                consumed.insert(si);
            }
            let shotd = shot_idx.and_then(|si| pbp[si].get("details"));
            let merged_scorer = shotd
                .and_then(|sd| sd.get("shooter"))
                .filter(|v| !v.is_null())
                .or_else(|| d.and_then(|x| x.get("scoredBy")).filter(|v| !v.is_null()))
                .or_else(|| d.and_then(|x| x.get("scorer")).filter(|v| !v.is_null()))
                .or_else(|| d.and_then(|x| x.get("player")).filter(|v| !v.is_null()))
                .cloned();
            let merged_assists = d
                .and_then(|x| x.get("assists"))
                .and_then(Value::as_array)
                .map(|arr| arr.iter().take(2).cloned().collect::<Vec<_>>());
            let merged_goalie = shotd
                .and_then(|sd| sd.get("goalie"))
                .filter(|v| !v.is_null())
                .or_else(|| d.and_then(|x| x.get("goalie")).filter(|v| !v.is_null()))
                .cloned();
            let x_val = d
                .and_then(|x| x.get("xLocation"))
                .filter(|v| !v.is_null())
                .or_else(|| shotd.and_then(|sd| sd.get("xLocation")).filter(|v| !v.is_null()))
                .cloned();
            let y_val = d
                .and_then(|x| x.get("yLocation"))
                .filter(|v| !v.is_null())
                .or_else(|| shotd.and_then(|sd| sd.get("yLocation")).filter(|v| !v.is_null()))
                .cloned();

            final_events.push(FinalEvent {
                raw_index: idx,
                computed_team_id: goal_team_id,
                override_event: None,
                merged_scorer,
                merged_assists,
                merged_goalie,
                x: x_val,
                y: y_val,
            });
            continue;
        }

        if etype == "shot" {
            let shooter_team_id = first_non_empty_str(&[
                d.and_then(|x| x.get("shooterTeamId")),
                d.and_then(|x| x.get("teamId")),
                d.and_then(|x| x.get("team_id")),
            ]);
            let mut has_matching_goal = false;
            if let Some(cands) = events_by_key.get(&key) {
                for &ci in cands {
                    let g = &pbp[ci];
                    if val_to_str(g.get("event")).to_lowercase() != "goal" {
                        continue;
                    }
                    let gtid = val_to_str(
                        g.get("details")
                            .and_then(|x| x.get("team"))
                            .and_then(|t| t.get("id")),
                    );
                    if gtid == shooter_team_id {
                        has_matching_goal = true;
                        break;
                    }
                }
            }
            if has_matching_goal {
                continue;
            }
            final_events.push(FinalEvent {
                raw_index: idx,
                computed_team_id: shooter_team_id,
                override_event: None,
                merged_scorer: None,
                merged_assists: None,
                merged_goalie: None,
                x: d.and_then(|x| x.get("xLocation")).cloned(),
                y: d.and_then(|x| x.get("yLocation")).cloned(),
            });
            continue;
        }

        if etype == "shootout" {
            let team_resolved = resolve_shootout_team(d, &home_id, &away_id, &lineup_index);
            let so_goal = boolish(d.and_then(|x| x.get("isGoal")))
                || boolish(
                    d.and_then(|x| x.get("properties"))
                        .and_then(|p| p.get("isGoal")),
                );
            final_events.push(FinalEvent {
                raw_index: idx,
                computed_team_id: team_resolved,
                override_event: Some(if so_goal {
                    "SO_goal".to_string()
                } else {
                    "SO_miss".to_string()
                }),
                merged_scorer: None,
                merged_assists: None,
                merged_goalie: None,
                x: None,
                y: None,
            });
            continue;
        }

        if etype == "penalty" {
            let mut commit_id = val_to_str(
                d.and_then(|x| x.get("againstTeam"))
                    .and_then(|t| t.get("id")),
            );
            if commit_id.is_empty() {
                commit_id = first_non_empty_str(&[
                    d.and_then(|x| x.get("teamId")),
                    d.and_then(|x| x.get("team_id")),
                ]);
            }
            final_events.push(FinalEvent {
                raw_index: idx,
                computed_team_id: commit_id,
                override_event: None,
                merged_scorer: None,
                merged_assists: None,
                merged_goalie: None,
                x: None,
                y: None,
            });
            continue;
        }

        if matches!(etype.as_str(), "block" | "blocked-shot" | "blocked_shot") {
            let mut shooter_team_id = val_to_str(
                d.and_then(|x| x.get("againstTeam"))
                    .and_then(|t| t.get("id")),
            );
            if shooter_team_id.is_empty() {
                shooter_team_id = val_to_str(d.and_then(|x| x.get("shooterTeamId")));
            }
            if shooter_team_id.is_empty() {
                if let Some(g) = d.and_then(|x| x.get("goalie")) {
                    let g_team = lineup_index.get_player_team(g);
                    if !g_team.is_empty() {
                        if g_team == away_id {
                            shooter_team_id = home_id.clone();
                        } else if g_team == home_id {
                            shooter_team_id = away_id.clone();
                        }
                    }
                }
            }
            let computed = if !shooter_team_id.is_empty() {
                shooter_team_id
            } else {
                first_non_empty_str(&[
                    d.and_then(|x| x.get("teamId")),
                    d.and_then(|x| x.get("team_id")),
                    d.and_then(|x| x.get("team")).and_then(|t| t.get("id")),
                ])
            };
            final_events.push(FinalEvent {
                raw_index: idx,
                computed_team_id: computed,
                override_event: None,
                merged_scorer: None,
                merged_assists: None,
                merged_goalie: None,
                x: d.and_then(|x| x.get("xLocation")).cloned(),
                y: d.and_then(|x| x.get("yLocation")).cloned(),
            });
            continue;
        }

        let computed = first_non_empty_str(&[
            d.and_then(|x| x.get("teamId")),
            d.and_then(|x| x.get("team_id")),
            d.and_then(|x| x.get("shooterTeamId")),
            d.and_then(|x| x.get("scorerTeamId")),
            d.and_then(|x| x.get("team")).and_then(|t| t.get("id")),
        ]);
        final_events.push(FinalEvent {
            raw_index: idx,
            computed_team_id: computed,
            override_event: None,
            merged_scorer: None,
            merged_assists: None,
            merged_goalie: None,
            x: None,
            y: None,
        });
    }

    // Ensure shootout events alternate when team missing
    fix_shootout_teams(&mut final_events, pbp, &home_id, &away_id);

    // Compute manpower strengths + empty-net tags
    let is_regular = game.season_state.eq_ignore_ascii_case("regular season");
    let strengths_base = compute_strengths(&final_events, pbp, &home_id, &away_id, is_regular);
    let empty_net_tags = compute_empty_net_tags(&final_events, pbp, &home_id, &away_id);
    let mut strengths = strengths_base.clone();
    for (i_tag, tag) in empty_net_tags.iter().enumerate() {
        if !tag.is_empty() && i_tag < strengths.len() {
            strengths[i_tag] = tag.clone();
        }
    }

    let zones = ZoneClassifier::global();
    let xg_model = XgModel::global();

    let mut home_goals: i32 = 0;
    let mut away_goals: i32 = 0;
    let mut eid: usize = 1;

    for (i, fev) in final_events.iter().enumerate() {
        let ev = &pbp[fev.raw_index];
        let d = ev.get("details");
        let raw_ev_label = fev
            .override_event
            .as_deref()
            .unwrap_or_else(|| ev.get("event").and_then(Value::as_str).unwrap_or(""));
        let ev_key_norm = normalize_key(raw_ev_label);
        let event_type = prettify_event_label(&ev_key_norm);

        let mut team_id = fev.computed_team_id.clone();
        if matches!(
            ev_key_norm.as_str(),
            "shot" | "goal" | "block" | "blocked_shot" | "so_goal" | "so_miss"
        ) {
            let shooter_like = d
                .and_then(|x| x.get("shooter"))
                .or_else(|| d.and_then(|x| x.get("player")))
                .or_else(|| d.and_then(|x| x.get("scoredBy")));
            let mut inferred = shooter_like
                .map(|p| lineup_index.get_player_team(p))
                .unwrap_or_default();
            if inferred.is_empty() {
                if let Some(g) = d.and_then(|x| x.get("goalie")).filter(|v| v.is_object()) {
                    let g_team = lineup_index.get_player_team(g);
                    if !g_team.is_empty() {
                        if g_team == away_id {
                            inferred = home_id.clone();
                        } else if g_team == home_id {
                            inferred = away_id.clone();
                        }
                    }
                }
            }
            if !inferred.is_empty() {
                team_id = inferred;
            }
            if team_id.is_empty() {
                let stid = val_to_str(d.and_then(|x| x.get("shooterTeamId")));
                if !stid.is_empty() {
                    team_id = stid;
                }
            }
        } else if ev_key_norm == "penalty" {
            let taker_like = d
                .and_then(|x| x.get("takenBy"))
                .or_else(|| d.and_then(|x| x.get("player")))
                .or_else(|| d.and_then(|x| x.get("servedBy")));
            let mut inferred = taker_like
                .map(|p| lineup_index.get_player_team(p))
                .unwrap_or_default();
            if inferred.is_empty() {
                if let Some(dr) = d.and_then(|x| x.get("drawnBy")) {
                    let draw_team = lineup_index.get_player_team(dr);
                    if !draw_team.is_empty() {
                        if draw_team == away_id {
                            inferred = home_id.clone();
                        } else if draw_team == home_id {
                            inferred = away_id.clone();
                        }
                    }
                }
            }
            if inferred.is_empty() {
                inferred = first_non_empty_str(&[
                    d.and_then(|x| x.get("team")).and_then(|t| t.get("id")),
                    d.and_then(|x| x.get("teamId")),
                    d.and_then(|x| x.get("team_id")),
                ]);
            }
            if !inferred.is_empty() {
                team_id = inferred;
            }
        }

        // Derive team name and venue
        let home_name = game.home_team.as_str();
        let away_name = game.away_team.as_str();
        let mut pref_tid = match ev_key_norm.as_str() {
            "goal" => {
                if !fev.computed_team_id.is_empty() {
                    fev.computed_team_id.clone()
                } else {
                    val_to_str(d.and_then(|x| x.get("team")).and_then(|t| t.get("id")))
                }
            }
            "shot" | "so_goal" | "so_miss" => val_to_str(d.and_then(|x| x.get("shooterTeamId"))),
            "penalty" => val_to_str(
                d.and_then(|x| x.get("againstTeam"))
                    .and_then(|t| t.get("id")),
            ),
            "hit" => val_to_str(d.and_then(|x| x.get("teamId"))),
            "block" | "blocked_shot" => {
                let mut st = val_to_str(
                    d.and_then(|x| x.get("againstTeam"))
                        .and_then(|t| t.get("id")),
                );
                if st.is_empty() {
                    st = val_to_str(d.and_then(|x| x.get("shooterTeamId")));
                }
                if st.is_empty() {
                    if let Some(g) = d.and_then(|x| x.get("goalie")) {
                        let g_team = lineup_index.get_player_team(g);
                        if !g_team.is_empty() {
                            if g_team == away_id {
                                st = home_id.clone();
                            } else if g_team == home_id {
                                st = away_id.clone();
                            }
                        }
                    }
                }
                if st.is_empty() {
                    if let Some(bp) = d
                        .and_then(|x| x.get("player"))
                        .or_else(|| d.and_then(|x| x.get("blocker")))
                    {
                        st = lineup_index.get_player_team(bp);
                    }
                }
                st
            }
            _ => String::new(),
        };
        if pref_tid.is_empty() && !team_id.is_empty() {
            pref_tid = team_id.clone();
        }

        let mut resolved = false;
        let mut team_name = String::new();
        let mut is_home: Option<bool> = None;

        if !pref_tid.is_empty() {
            if !home_id.is_empty() && pref_tid == home_id {
                team_name = home_name.to_string();
                is_home = Some(true);
                resolved = true;
            } else if !away_id.is_empty() && pref_tid == away_id {
                team_name = away_name.to_string();
                is_home = Some(false);
                resolved = true;
            } else if let Some(ab) = id_to_abbr.get(&pref_tid) {
                if let Some(nm) = code_to_name.get(ab).filter(|s| !s.is_empty()) {
                    team_name = nm.clone();
                    if !home_name.is_empty() && nm.eq_ignore_ascii_case(home_name) {
                        is_home = Some(true);
                    } else if !away_name.is_empty() && nm.eq_ignore_ascii_case(away_name) {
                        is_home = Some(false);
                    }
                    resolved = true;
                }
            }
        }

        if !resolved {
            let ab = first_non_empty_str(&[
                d.and_then(|x| x.get("team"))
                    .and_then(|t| t.get("abbreviation")),
                d.and_then(|x| x.get("againstTeam"))
                    .and_then(|t| t.get("abbreviation")),
            ]);
            if !ab.is_empty() {
                if let Some(nm) = code_to_name.get(&ab).filter(|s| !s.is_empty()) {
                    team_name = nm.clone();
                    if !home_name.is_empty() && nm.eq_ignore_ascii_case(home_name) {
                        is_home = Some(true);
                    } else if !away_name.is_empty() && nm.eq_ignore_ascii_case(away_name) {
                        is_home = Some(false);
                    }
                    resolved = true;
                }
            }
        }

        if team_name.is_empty() {
            team_name = first_non_empty_str(&[
                d.and_then(|x| x.get("team")).and_then(|t| t.get("name")),
                d.and_then(|x| x.get("team"))
                    .and_then(|t| t.get("fullName")),
            ]);
        }

        if !resolved {
            if !team_id.is_empty() && !game.home_team_id.is_empty() {
                is_home = Some(team_id == game.home_team_id);
                resolved = true;
            } else if !team_name.is_empty() && team_name.eq_ignore_ascii_case(home_name) {
                is_home = Some(true);
                resolved = true;
            } else if !team_name.is_empty() && team_name.eq_ignore_ascii_case(away_name) {
                is_home = Some(false);
                resolved = true;
            } else {
                let nf_ht = fold_accents_lower(home_name);
                let nf_at = fold_accents_lower(away_name);
                let nf_tn = fold_accents_lower(&team_name);
                let ht_tok = nf_ht.split(' ').next().unwrap_or("");
                let at_tok = nf_at.split(' ').next().unwrap_or("");
                if !ht_tok.is_empty() && nf_tn.contains(ht_tok) {
                    is_home = Some(true);
                    resolved = true;
                } else if !at_tok.is_empty() && nf_tn.contains(at_tok) {
                    is_home = Some(false);
                    resolved = true;
                }
            }
        }

        let venue = match (resolved, is_home) {
            (true, Some(true)) => "Home",
            (true, Some(false)) => "Away",
            _ => "",
        };
        if resolved {
            if let Some(ih) = is_home {
                let snapped = if ih { home_name } else { away_name };
                if !snapped.is_empty() {
                    team_name = snapped.to_string();
                }
            }
        }

        // Player fields
        let mut p1_no = String::new();
        let mut p1_name = String::new();
        let mut p2_no = String::new();
        let mut p2_name = String::new();
        let mut p3_no = String::new();
        let mut p3_name = String::new();
        let mut g_no = String::new();
        let mut goalie_name = String::new();

        if matches!(ev_key_norm.as_str(), "goal" | "so_goal") {
            let scorer = fev
                .merged_scorer
                .as_ref()
                .or_else(|| d.and_then(|x| x.get("scoredBy")))
                .or_else(|| d.and_then(|x| x.get("scorer")))
                .or_else(|| d.and_then(|x| x.get("player")));
            if let Some(s) = scorer.filter(|v| v.is_object()) {
                (p1_no, p1_name) = extract_player_no_name(s);
            }
            let assists_slice: Vec<&Value> = if let Some(ma) = &fev.merged_assists {
                ma.iter().collect()
            } else {
                d.and_then(|x| x.get("assists"))
                    .and_then(Value::as_array)
                    .map(|a| a.iter().collect())
                    .unwrap_or_default()
            };
            if let Some(a1) = assists_slice.first().copied().filter(|v| v.is_object()) {
                (p2_no, p2_name) = extract_player_no_name(a1);
            }
            if let Some(a2) = assists_slice.get(1).copied().filter(|v| v.is_object()) {
                (p3_no, p3_name) = extract_player_no_name(a2);
            }
            let gsrc = fev
                .merged_goalie
                .as_ref()
                .or_else(|| d.and_then(|x| x.get("goalie")));
            if let Some(g) = gsrc.filter(|v| v.is_object()) {
                (g_no, goalie_name) = extract_player_no_name(g);
            }
        } else if ev_key_norm == "penalty" {
            let taker = d
                .and_then(|x| x.get("takenBy"))
                .or_else(|| d.and_then(|x| x.get("player")))
                .or_else(|| d.and_then(|x| x.get("servedBy")));
            if let Some(t) = taker.filter(|v| v.is_object()) {
                (p1_no, p1_name) = extract_player_no_name(t);
            }
            if let Some(dr) = d.and_then(|x| x.get("drawnBy")).filter(|v| v.is_object()) {
                (p2_no, p2_name) = extract_player_no_name(dr);
            }
        } else {
            let player = d
                .and_then(|x| x.get("shooter"))
                .or_else(|| d.and_then(|x| x.get("player")));
            if let Some(p) = player.filter(|v| v.is_object()) {
                (p1_no, p1_name) = extract_player_no_name(p);
            }
            if let Some(g) = d.and_then(|x| x.get("goalie")).filter(|v| v.is_object()) {
                (g_no, goalie_name) = extract_player_no_name(g);
            }
        }

        // On-ice players
        let plus_players = first_array(
            d,
            &["plus_players", "plusPlayers", "homePlayers", "homeOnIce"],
        );
        let minus_players = first_array(
            d,
            &["minus_players", "minusPlayers", "awayPlayers", "awayOnIce"],
        );
        let (home_players, away_players) = if is_home == Some(true) {
            (plus_players, minus_players)
        } else {
            (minus_players, plus_players)
        };
        let home_players_no = format_player_nos(home_players);
        let home_players_names = format_player_names(home_players);
        let away_players_no = format_player_nos(away_players);
        let away_players_names = format_player_names(away_players);

        // Period value
        let period = if matches!(ev_key_norm.as_str(), "so_goal" | "so_miss") {
            "SO".to_string()
        } else {
            match d.and_then(|x| x.get("period")) {
                Some(Value::Object(po)) => {
                    first_non_empty_str(&[po.get("shortName"), po.get("id")])
                }
                Some(other) => val_to_str(Some(other)),
                None => String::new(),
            }
        };

        // Coordinates (oriented so shooting team attacks +X)
        let x_raw = fev
            .x
            .as_ref()
            .filter(|v| !v.is_null())
            .or_else(|| {
                d.and_then(|x| x.get("xLocation"))
                    .filter(|v| !v.is_null())
            })
            .or_else(|| d.and_then(|x| x.get("xCoord")).filter(|v| !v.is_null()));
        let y_raw = fev
            .y
            .as_ref()
            .filter(|v| !v.is_null())
            .or_else(|| {
                d.and_then(|x| x.get("yLocation"))
                    .filter(|v| !v.is_null())
            })
            .or_else(|| d.and_then(|x| x.get("yCoord")).filter(|v| !v.is_null()));

        let xr = val_to_f64(x_raw);
        let yr = val_to_f64(y_raw);
        let (x_or, y_or) = match (xr, yr, is_home) {
            (Some(xv), Some(yv), Some(true)) => (Some(600.0 - xv), Some(300.0 - yv)),
            _ => (xr, yr),
        };
        let x_norm = x_or.map(convert_x).unwrap_or_default();
        let y_norm = y_or.map(convert_y).unwrap_or_default();

        // BoxID using oriented normalized coords
        let box_id = match (x_norm.parse::<f64>().ok(), y_norm.parse::<f64>().ok()) {
            (Some(px), Some(py)) => zones.classify(px, py).unwrap_or("").to_string(),
            _ => String::new(),
        };

        // Running ScoreState computed before applying goal increment
        let (score_state, score_diff_i32) = if let Some(ih) = is_home {
            let diff = if ih {
                home_goals - away_goals
            } else {
                away_goals - home_goals
            };
            if ev_key_norm == "goal" {
                if ih {
                    home_goals += 1;
                } else {
                    away_goals += 1;
                }
            }
            (diff.to_string(), diff)
        } else {
            (String::new(), 0)
        };

        // xG for Shots and Goals only
        let is_ena = empty_net_tags
            .get(i)
            .is_some_and(|tag| tag.contains("ENA"));
        let xg_val = if matches!(ev_key_norm.as_str(), "shot" | "goal") {
            let base_str = strengths_base.get(i).map(String::as_str).unwrap_or("");
            xg_model.predict_formatted(base_str, score_diff_i32, &box_id, is_ena)
        } else {
            String::new()
        };

        // For ENA events there is no goalie to shoot against.
        if is_ena {
            g_no.clear();
            goalie_name.clear();
        }

        let eid_str = eid.to_string();
        let ts_str = val_to_str(d.and_then(|x| x.get("time")));
        let strength_str = strengths.get(i).map(String::as_str).unwrap_or("");

        let _ = wtr.write_record([
            eid_str.as_str(),
            ts_str.as_str(),
            event_type.as_str(),
            team_name.as_str(),
            venue,
            home_name,
            away_name,
            period.as_str(),
            "event",
            strength_str,
            p1_no.as_str(),
            p1_name.as_str(),
            p2_no.as_str(),
            p2_name.as_str(),
            p3_no.as_str(),
            p3_name.as_str(),
            g_no.as_str(),
            goalie_name.as_str(),
            "",
            home_players_no.as_str(),
            home_players_names.as_str(),
            "",
            away_players_no.as_str(),
            away_players_names.as_str(),
            x_norm.as_str(),
            y_norm.as_str(),
            xg_val.as_str(),
            score_state.as_str(),
            box_id.as_str(),
            game_id,
            game_date.as_str(),
            "PWHL",
            game.season_year.as_str(),
            game.season_state.as_str(),
        ]);
        eid += 1;
    }

    String::from_utf8(wtr.into_inner().unwrap_or_default()).unwrap_or_default()
}

// ============================================================================
// Internal types & helpers
// ============================================================================

struct FinalEvent {
    raw_index: usize,
    computed_team_id: String,
    override_event: Option<String>,
    merged_scorer: Option<Value>,
    merged_assists: Option<Vec<Value>>,
    merged_goalie: Option<Value>,
    x: Option<Value>,
    y: Option<Value>,
}

#[derive(Default)]
struct LineupIndex {
    ids: HashMap<String, String>,
    names: HashMap<String, String>,
    names_last: HashMap<String, HashSet<String>>,
    home_numbers: HashSet<String>,
    away_numbers: HashSet<String>,
    home_id: String,
    away_id: String,
}

impl LineupIndex {
    fn from_summary(summary: Option<&Value>, home_id: &str, away_id: &str) -> Self {
        let mut idx = Self {
            home_id: home_id.to_string(),
            away_id: away_id.to_string(),
            ..Default::default()
        };
        let Some(sum) = summary.and_then(Value::as_object) else {
            return idx;
        };
        for (side, is_home) in [("homeTeam", true), ("visitingTeam", false)] {
            let team_id = if is_home { home_id } else { away_id };
            let Some(team) = sum.get(side).and_then(Value::as_object) else {
                continue;
            };
            for grp in ["goalies", "skaters"] {
                let Some(arr) = team.get(grp).and_then(Value::as_array) else {
                    continue;
                };
                for p in arr {
                    idx.add_player(p, team_id, is_home);
                }
            }
        }
        idx
    }

    fn add_player(&mut self, p: &Value, team_id: &str, is_home: bool) {
        let Some(pobj) = p.as_object() else { return };
        let info = pobj.get("info");
        let pid = first_non_empty_str(&[
            info.and_then(|i| i.get("id")),
            info.and_then(|i| i.get("playerId")),
            info.and_then(|i| i.get("playerID")),
            pobj.get("id"),
        ]);
        if !pid.is_empty() {
            // Hardcoded override matching export_utils.py: id 31 -> Montréal Victoire (team 3)
            let tid = if pid == "31" { "3" } else { team_id };
            self.ids.insert(pid, tid.to_string());
        }
        let first = val_to_str(info.and_then(|i| i.get("firstName"))).trim().to_string();
        let last = val_to_str(info.and_then(|i| i.get("lastName"))).trim().to_string();
        let full = {
            let joined = format!("{first} {last}").trim().to_string();
            if !joined.is_empty() {
                joined
            } else {
                val_to_str(pobj.get("name")).trim().to_string()
            }
        };
        let nf = normalize_player_name(&full);
        let nl = normalize_player_name(&last);
        if !nf.is_empty() {
            self.names.insert(nf, team_id.to_string());
        }
        if !nl.is_empty() {
            self.names_last
                .entry(nl)
                .or_default()
                .insert(team_id.to_string());
        }
        let num = first_non_empty_str(&[
            info.and_then(|i| i.get("jerseyNumber")),
            pobj.get("jersey"),
        ])
        .trim()
        .to_string();
        if !num.is_empty() {
            if is_home {
                self.home_numbers.insert(num);
            } else {
                self.away_numbers.insert(num);
            }
        }
    }

    fn get_player_team(&self, player: &Value) -> String {
        if player.is_null() {
            return String::new();
        }
        if let Some(pobj) = player.as_object() {
            let pid = first_non_empty_str(&[
                pobj.get("id"),
                pobj.get("playerId"),
                pobj.get("playerID"),
            ])
            .trim()
            .to_string();
            if pid == "31" {
                return "3".to_string();
            }
            if !pid.is_empty() {
                if let Some(t) = self.ids.get(&pid) {
                    return t.clone();
                }
            }
            let raw_name = {
                let direct = first_non_empty_str(&[pobj.get("name"), pobj.get("fullName")]);
                if !direct.is_empty() {
                    direct
                } else {
                    format!(
                        "{} {}",
                        val_to_str(pobj.get("firstName")),
                        val_to_str(pobj.get("lastName"))
                    )
                    .trim()
                    .to_string()
                }
            };
            let name_key = normalize_player_name(&raw_name);
            if !name_key.is_empty() {
                if let Some(t) = self.names.get(&name_key) {
                    return t.clone();
                }
            }
            let last_raw = {
                let ln = val_to_str(pobj.get("lastName"));
                if !ln.is_empty() {
                    ln
                } else {
                    raw_name.split(' ').next_back().unwrap_or("").to_string()
                }
            };
            let last_key = normalize_player_name(&last_raw);
            if !last_key.is_empty() {
                if let Some(set) = self.names_last.get(&last_key) {
                    if set.len() == 1 {
                        return set.iter().next().cloned().unwrap_or_default();
                    }
                }
            }
            let num = first_non_empty_str(&[pobj.get("jerseyNumber"), pobj.get("jersey")])
                .trim()
                .to_string();
            if !num.is_empty() {
                if self.home_numbers.contains(&num) && !self.away_numbers.contains(&num) {
                    return self.home_id.clone();
                }
                if self.away_numbers.contains(&num) && !self.home_numbers.contains(&num) {
                    return self.away_id.clone();
                }
            }
            return String::new();
        }

        let s = val_to_str(Some(player)).trim().to_string();
        if s.is_empty() {
            return String::new();
        }
        let name_key = normalize_player_name(&s);
        if let Some(t) = self.names.get(&name_key) {
            return t.clone();
        }
        let last_key = normalize_player_name(s.split(' ').next_back().unwrap_or(""));
        if let Some(set) = self.names_last.get(&last_key) {
            if set.len() == 1 {
                return set.iter().next().cloned().unwrap_or_default();
            }
        }
        if s.chars().all(|c| c.is_ascii_digit()) {
            if self.home_numbers.contains(&s) && !self.away_numbers.contains(&s) {
                return self.home_id.clone();
            }
            if self.away_numbers.contains(&s) && !self.home_numbers.contains(&s) {
                return self.away_id.clone();
            }
        }
        String::new()
    }
}

fn resolve_shootout_team(
    details: Option<&Value>,
    home_id: &str,
    away_id: &str,
    lineup_index: &LineupIndex,
) -> String {
    let direct = first_non_empty_str(&[
        details.and_then(|d| d.get("team")).and_then(|t| t.get("id")),
        details.and_then(|d| d.get("teamId")),
        details.and_then(|d| d.get("team_id")),
    ])
    .trim()
    .to_string();
    if !direct.is_empty() && (direct == home_id || direct == away_id) {
        return direct;
    }
    let shooter = details
        .and_then(|d| d.get("shooter"))
        .or_else(|| details.and_then(|d| d.get("player")))
        .or_else(|| details.and_then(|d| d.get("scoredBy")));
    if let Some(s) = shooter {
        let via = lineup_index.get_player_team(s);
        if !via.is_empty() {
            return via;
        }
    }
    if let Some(g) = details.and_then(|d| d.get("goalie")) {
        let g_team = lineup_index.get_player_team(g);
        if !g_team.is_empty() {
            return if g_team == away_id {
                home_id.to_string()
            } else {
                away_id.to_string()
            };
        }
    }
    String::new()
}

fn fix_shootout_teams(
    events: &mut [FinalEvent],
    pbp: &[Value],
    home_id: &str,
    away_id: &str,
) {
    let mut idxs = Vec::new();
    for (i, ev) in events.iter().enumerate() {
        let lbl = ev
            .override_event
            .as_deref()
            .unwrap_or_else(|| pbp[ev.raw_index].get("event").and_then(Value::as_str).unwrap_or(""))
            .to_uppercase();
        let raw_ev = val_to_str(pbp[ev.raw_index].get("event")).to_lowercase();
        if matches!(lbl.as_str(), "SO_GOAL" | "SO_MISS") || raw_ev == "shootout" {
            idxs.push(i);
        }
    }
    if idxs.is_empty() {
        return;
    }
    let mut start = String::new();
    let mut second = String::new();
    for &i in &idxs {
        let t = events[i].computed_team_id.trim().to_string();
        if !t.is_empty() && (t == home_id || t == away_id) {
            if start.is_empty() {
                start = t;
            } else if second.is_empty() && t != start {
                second = t;
                break;
            }
        }
    }
    if start.is_empty() {
        start = if !away_id.is_empty() {
            away_id.to_string()
        } else {
            home_id.to_string()
        };
    }
    if second.is_empty() {
        let _ = if start == away_id { home_id } else { away_id };
    }
    let other = |t: &str| -> String {
        if t == away_id {
            home_id.to_string()
        } else {
            away_id.to_string()
        }
    };
    let mut current = start;
    for &i in &idxs {
        let t = events[i].computed_team_id.trim().to_string();
        if t.is_empty() || (t != home_id && t != away_id) {
            events[i].computed_team_id = current.clone();
        } else if t != current {
            current = t;
        }
        current = other(&current);
    }
}

#[derive(Clone)]
struct PenaltyEntry {
    team_id: String,
    duration: i32,
    releasable: bool,
    follow_on: Vec<i32>,
    follow_on_releasable: Vec<bool>,
    end_pi: i32,
    end_ts: i32,
}

fn compute_end(pi: i32, ts: i32, dur: i32) -> (i32, i32) {
    let mut end_pi = pi;
    let mut end_ts = ts + dur;
    while end_ts >= 1200 {
        end_ts -= 1200;
        end_pi += 1;
    }
    (end_pi, end_ts)
}

fn compute_strengths(
    events: &[FinalEvent],
    pbp: &[Value],
    home_id: &str,
    away_id: &str,
    is_regular: bool,
) -> Vec<String> {
    struct OrderItem {
        i: usize,
        pi: i32,
        ts: i32,
    }

    let mut order: Vec<OrderItem> = events
        .iter()
        .enumerate()
        .map(|(i, fe)| {
            let d = pbp[fe.raw_index].get("details");
            OrderItem {
                i,
                pi: period_index(d),
                ts: to_seconds(&val_to_str(d.and_then(|x| x.get("time")))),
            }
        })
        .collect();
    order.sort_by_key(|x| (x.pi, x.ts, x.i));

    let mut active: Vec<PenaltyEntry> = Vec::new();
    let mut pending: Vec<PenaltyEntry> = Vec::new();
    let mut results: HashMap<usize, String> = HashMap::with_capacity(events.len());

    let schedule_follow_on = |pi: i32,
                              ts: i32,
                              pen_entry: &PenaltyEntry,
                              active: &mut Vec<PenaltyEntry>,
                              pending: &mut Vec<PenaltyEntry>| {
        if pen_entry.follow_on.is_empty() {
            return;
        }
        let seg_dur = pen_entry.follow_on[0];
        let rel = pen_entry
            .follow_on_releasable
            .first()
            .copied()
            .unwrap_or(true);
        let remaining = pen_entry.follow_on[1..].to_vec();
        let remaining_flags = if pen_entry.follow_on_releasable.len() > 1 {
            pen_entry.follow_on_releasable[1..].to_vec()
        } else {
            Vec::new()
        };
        let team_id = pen_entry.team_id.clone();
        let count = active.iter().filter(|p| p.team_id == team_id).count();
        let (end_pi, end_ts) = if count < 2 {
            compute_end(pi, ts, seg_dur)
        } else {
            (0, 0)
        };
        let entry = PenaltyEntry {
            team_id,
            duration: seg_dur,
            releasable: rel,
            follow_on: remaining,
            follow_on_releasable: remaining_flags,
            end_pi,
            end_ts,
        };
        if count < 2 {
            active.push(entry);
        } else {
            pending.push(entry);
        }
    };

    let pop_expired = |pi: i32,
                       ts: i32,
                       active: &mut Vec<PenaltyEntry>,
                       pending: &mut Vec<PenaltyEntry>| {
        for j in (0..active.len()).rev() {
            if pi > active[j].end_pi || (pi == active[j].end_pi && ts >= active[j].end_ts) {
                let removed = active.remove(j);
                schedule_follow_on(pi, ts, &removed, active, pending);
            }
        }
        if !pending.is_empty() {
            let mut counts: HashMap<String, usize> = HashMap::new();
            for a in active.iter() {
                *counts.entry(a.team_id.clone()).or_insert(0) += 1;
            }
            let mut k = 0;
            while k < pending.len() {
                let c = counts.get(&pending[k].team_id).copied().unwrap_or(0);
                if c < 2 {
                    let mut pen = pending.remove(k);
                    let (end_pi, end_ts) = compute_end(pi, ts, pen.duration);
                    pen.end_pi = end_pi;
                    pen.end_ts = end_ts;
                    *counts.entry(pen.team_id.clone()).or_insert(0) += 1;
                    active.push(pen);
                } else {
                    k += 1;
                }
            }
        }
    };

    let add_penalty = |pi: i32,
                       ts: i32,
                       minutes_i: i32,
                       team_id: &str,
                       active: &mut Vec<PenaltyEntry>,
                       pending: &mut Vec<PenaltyEntry>| {
        let (segments, releasable_flags): (Vec<i32>, Vec<bool>) = match minutes_i {
            4 => (vec![120, 120], vec![true, true]),
            5 => (vec![300], vec![false]),
            2 => (vec![120], vec![true]),
            other => {
                let dur = other * 60;
                (vec![dur], vec![dur <= 120])
            }
        };
        let seg_dur = segments[0];
        let rel = releasable_flags[0];
        let count = active.iter().filter(|p| p.team_id == team_id).count();
        let (end_pi, end_ts) = if count < 2 {
            compute_end(pi, ts, seg_dur)
        } else {
            (0, 0)
        };
        let entry = PenaltyEntry {
            team_id: team_id.to_string(),
            duration: seg_dur,
            releasable: rel,
            follow_on: segments[1..].to_vec(),
            follow_on_releasable: releasable_flags[1..].to_vec(),
            end_pi,
            end_ts,
        };
        if count < 2 {
            active.push(entry);
        } else {
            pending.push(entry);
        }
    };

    let n = order.len();
    let mut i = 0;
    while i < n {
        let group_start = i;
        let pi = order[i].pi;
        let ts = order[i].ts;
        pop_expired(pi, ts, &mut active, &mut pending);
        let mut j = i + 1;
        while j < n && order[j].pi == pi && order[j].ts == ts {
            j += 1;
        }

        // Emit strengths for this timestamp group
        for item in &order[group_start..j] {
            let fe = &events[item.i];
            let ev = &pbp[fe.raw_index];
            let d = ev.get("details");
            let et = val_to_str(ev.get("event")).to_lowercase();
            let pt = val_to_str(d.and_then(|x| x.get("penaltyType"))).to_lowercase();
            if et == "shootout"
                || pt.contains("penalty shot")
                || boolish(d.and_then(|x| x.get("isPenaltyShot")))
            {
                results.insert(item.i, "1v0".to_string());
                continue;
            }
            let home_p = active.iter().filter(|p| p.team_id == home_id).count() as i32;
            let away_p = active.iter().filter(|p| p.team_id == away_id).count() as i32;
            let is_ot = pi == 4;
            let (home_base, away_base) = if is_ot && is_regular {
                ((3 + away_p).min(5), (3 + home_p).min(5))
            } else {
                ((5 - home_p).max(3), (5 - away_p).max(3))
            };
            let is_home = !fe.computed_team_id.is_empty() && fe.computed_team_id == home_id;
            let s = if is_home {
                format!("{home_base}v{away_base}")
            } else {
                format!("{away_base}v{home_base}")
            };
            results.insert(item.i, s);
        }

        // Collect penalties at this exact timestamp for coincidental evaluation
        struct PenEvt {
            team: String,
            minutes: i32,
            is_shot: bool,
        }
        let mut pen_events: Vec<PenEvt> = Vec::new();
        for item in &order[group_start..j] {
            let fe = &events[item.i];
            let ev = &pbp[fe.raw_index];
            if !val_to_str(ev.get("event")).eq_ignore_ascii_case("penalty") {
                continue;
            }
            let d = ev.get("details");
            let pen_type = val_to_str(d.and_then(|x| x.get("penaltyType"))).to_lowercase();
            let is_shot = pen_type.contains("penalty shot")
                || boolish(d.and_then(|x| x.get("isPenaltyShot")));
            let minutes_int = d
                .and_then(|x| x.get("minutes").or_else(|| x.get("penaltyMinutes")))
                .and_then(val_to_i32)
                .unwrap_or(2);
            let mut penalized_team = val_to_str(
                d.and_then(|x| x.get("againstTeam"))
                    .and_then(|t| t.get("id")),
            )
            .trim()
            .to_string();
            if penalized_team.is_empty() {
                penalized_team = fe.computed_team_id.trim().to_string();
            }
            pen_events.push(PenEvt {
                team: penalized_team,
                minutes: minutes_int,
                is_shot,
            });
        }

        if !pen_events.is_empty() {
            let mut dur_team_counts: HashMap<i32, HashMap<String, usize>> = HashMap::new();
            for pe in &pen_events {
                if pe.is_shot || pe.minutes >= 10 || pe.team.is_empty() {
                    continue;
                }
                *dur_team_counts
                    .entry(pe.minutes)
                    .or_default()
                    .entry(pe.team.clone())
                    .or_insert(0) += 1;
            }
            let mut coincidental_durs: HashSet<i32> = HashSet::new();
            for (dur, tcounts) in &dur_team_counts {
                if tcounts.len() < 2 {
                    continue;
                }
                let unique_counts: HashSet<usize> = tcounts.values().copied().collect();
                if unique_counts.len() == 1 {
                    coincidental_durs.insert(*dur);
                }
            }
            for pe in &pen_events {
                if pe.is_shot
                    || pe.minutes >= 10
                    || pe.team.is_empty()
                    || coincidental_durs.contains(&pe.minutes)
                {
                    continue;
                }
                add_penalty(pi, ts, pe.minutes, &pe.team, &mut active, &mut pending);
            }
        }

        // Expire one releasable segment on PP/SH goals
        for item in &order[group_start..j] {
            let fe = &events[item.i];
            let ev = &pbp[fe.raw_index];
            if !val_to_str(ev.get("event")).eq_ignore_ascii_case("goal") {
                continue;
            }
            let d = ev.get("details");
            let props = d.and_then(|x| x.get("properties"));
            let is_pp = boolish(props.and_then(|p| p.get("isPowerPlay")))
                || boolish(d.and_then(|x| x.get("isPowerPlay")))
                || boolish(d.and_then(|x| x.get("is_power_play")));
            let is_sh = boolish(props.and_then(|p| p.get("isShortHanded")))
                || boolish(d.and_then(|x| x.get("isShortHanded")))
                || boolish(d.and_then(|x| x.get("is_short_handed")));
            if is_pp || is_sh {
                let is_home = fe.computed_team_id == home_id;
                let opp = if is_home { away_id } else { home_id };
                if let Some((best_idx, _)) = active
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p.team_id == opp && p.releasable)
                    .min_by_key(|(_, p)| (p.end_pi, p.end_ts))
                {
                    let removed = active.remove(best_idx);
                    schedule_follow_on(pi, ts, &removed, &mut active, &mut pending);
                }
            }
        }

        i = j;
    }

    (0..events.len())
        .map(|idx| results.remove(&idx).unwrap_or_default())
        .collect()
}

fn compute_empty_net_tags(
    events: &[FinalEvent],
    pbp_all: &[Value],
    home_id_in: &str,
    away_id_in: &str,
) -> Vec<String> {
    let mut home_id = home_id_in.trim().to_string();
    let mut away_id = away_id_in.trim().to_string();

    let mut inferred_ids: Vec<String> = Vec::new();
    if home_id.is_empty() || away_id.is_empty() {
        for ev0 in pbp_all {
            let Some(d0) = ev0.get("details").and_then(Value::as_object) else {
                continue;
            };
            for key in ["team", "againstTeam"] {
                if let Some(tid) = d0
                    .get(key)
                    .and_then(|t| t.get("id"))
                    .map(|v| val_to_str(Some(v)).trim().to_string())
                    .filter(|s| !s.is_empty())
                {
                    if !inferred_ids.contains(&tid) {
                        inferred_ids.push(tid);
                    }
                }
            }
            if let Some(tid) = d0
                .get("shooterTeamId")
                .map(|v| val_to_str(Some(v)).trim().to_string())
                .filter(|s| !s.is_empty())
            {
                if !inferred_ids.contains(&tid) {
                    inferred_ids.push(tid);
                }
            }
        }
        inferred_ids.truncate(2);
        if home_id.is_empty() && !inferred_ids.is_empty() {
            home_id = inferred_ids[0].clone();
        }
        if away_id.is_empty() && inferred_ids.len() >= 2 {
            away_id = inferred_ids[1].clone();
        }
    }

    let mut team_ids_known: Vec<String> = [&home_id, &away_id]
        .into_iter()
        .filter(|s| !s.is_empty())
        .cloned()
        .collect();
    if team_ids_known.iter().collect::<HashSet<_>>().len() != 2 && inferred_ids.len() == 2 {
        team_ids_known = inferred_ids.clone();
        home_id = inferred_ids[0].clone();
        away_id = inferred_ids[1].clone();
    }

    let mut goalie_present: HashMap<String, bool> =
        team_ids_known.iter().map(|t| (t.clone(), true)).collect();
    let mut active_goalies: HashMap<String, HashSet<String>> = team_ids_known
        .iter()
        .map(|t| (t.clone(), HashSet::new()))
        .collect();

    // (pi, ts, raw_i, kind: 0=goalie_change 1=final_event, stable_i)
    let mut timeline: Vec<(i32, i32, usize, u8, usize)> = Vec::new();
    struct GcEntry {
        pi: i32,
        ts: i32,
        raw_i: usize,
        team_id: String,
        in_id: String,
        out_id: String,
    }
    let mut gc_entries: Vec<GcEntry> = Vec::new();

    for (raw_i, ev0) in pbp_all.iter().enumerate() {
        let et0 = val_to_str(ev0.get("event")).to_lowercase();
        if et0 != "goalie_change" && et0 != "goalie-change" {
            continue;
        }
        let d0 = ev0.get("details");
        let pi = period_index(d0);
        let ts = to_seconds(&val_to_str(d0.and_then(|x| x.get("time"))));
        timeline.push((pi, ts, raw_i, 0, raw_i));

        let tid0 = goalie_change_team_id(d0);
        let ci0 = get_ci(
            d0,
            &["GoalieComingIn", "goalieComingIn", "goalie_coming_in", "goalie_in"],
        );
        let co0 = get_ci(
            d0,
            &[
                "GoalieComingOut",
                "goalieComingOut",
                "goalie_coming_out",
                "goalie_out",
                "goalieGoingOut",
                "GoalieGoingOut",
                "goalie_going_out",
            ],
        );
        gc_entries.push(GcEntry {
            pi,
            ts,
            raw_i,
            team_id: tid0,
            in_id: goalie_identity(ci0),
            out_id: goalie_identity(co0),
        });
    }

    // Detect paired OUT-only + IN-only goalie substitutions within <= 2s
    let mut paired_sub_out_raw: HashSet<usize> = HashSet::new();
    for a in &gc_entries {
        if a.team_id.is_empty() || a.out_id.is_empty() || !a.in_id.is_empty() {
            continue;
        }
        for b in &gc_entries {
            if b.raw_i == a.raw_i || b.team_id != a.team_id || b.pi != a.pi {
                continue;
            }
            if !b.in_id.is_empty()
                && b.out_id.is_empty()
                && b.in_id != a.out_id
                && (b.ts - a.ts).abs() <= 2
            {
                paired_sub_out_raw.insert(a.raw_i);
                break;
            }
        }
    }

    for (stable_i, fe) in events.iter().enumerate() {
        let d2 = pbp_all[fe.raw_index].get("details");
        let pi = period_index(d2);
        let ts = to_seconds(&val_to_str(d2.and_then(|x| x.get("time"))));
        timeline.push((pi, ts, fe.raw_index, 1, stable_i));
    }

    timeline.sort_by_key(|x| (x.0, x.1, x.2, x.3));

    let mut tags = vec![String::new(); events.len()];
    for (_pi, _ts, raw_i, kind, stable_i) in timeline {
        if kind == 0 {
            let d0 = pbp_all[raw_i].get("details");
            let team_id = goalie_change_team_id(d0);
            if team_id.is_empty() {
                continue;
            }
            let coming_in = get_ci(
                d0,
                &["GoalieComingIn", "goalieComingIn", "goalie_coming_in", "goalie_in"],
            );
            let coming_out = get_ci(
                d0,
                &[
                    "GoalieComingOut",
                    "goalieComingOut",
                    "goalie_coming_out",
                    "goalie_out",
                    "goalieGoingOut",
                    "GoalieGoingOut",
                    "goalie_going_out",
                ],
            );
            let out_has = has_meaningful(coming_out);
            let in_has = has_meaningful(coming_in);
            let out_id = if out_has {
                goalie_identity(coming_out)
            } else {
                String::new()
            };
            let in_id = if in_has {
                goalie_identity(coming_in)
            } else {
                String::new()
            };

            if out_has {
                if !out_id.is_empty() {
                    let set = active_goalies.entry(team_id.clone()).or_default();
                    set.remove(&out_id);
                    if paired_sub_out_raw.contains(&raw_i) {
                        goalie_present.insert(team_id.clone(), true);
                    } else {
                        goalie_present.insert(team_id.clone(), !set.is_empty());
                    }
                } else {
                    active_goalies.insert(team_id.clone(), HashSet::new());
                    goalie_present.insert(team_id.clone(), false);
                }
            }
            if in_has {
                if !in_id.is_empty() {
                    active_goalies
                        .entry(team_id.clone())
                        .or_default()
                        .insert(in_id);
                }
                goalie_present.insert(team_id.clone(), true);
            }
            continue;
        }

        let fe = &events[stable_i];
        let team_id = fe.computed_team_id.trim();
        if !team_ids_known.iter().any(|t| t == team_id) {
            continue;
        }
        let opp = if team_ids_known.len() == 2 {
            if team_id == team_ids_known[0] {
                team_ids_known[1].as_str()
            } else {
                team_ids_known[0].as_str()
            }
        } else if team_id == home_id {
            away_id.as_str()
        } else {
            home_id.as_str()
        };

        let d2 = pbp_all[fe.raw_index].get("details");
        let props = d2.and_then(|x| x.get("properties"));
        let ena_flag = boolish(props.and_then(|p| p.get("isEmptyNet")))
            || boolish(d2.and_then(|x| x.get("isEmptyNet")))
            || boolish(d2.and_then(|x| x.get("is_empty_net")));

        let enf = !goalie_present.get(team_id).copied().unwrap_or(true);
        let ena = ena_flag || !goalie_present.get(opp).copied().unwrap_or(true);
        if enf && ena {
            tags[stable_i] = "ENF+ENA".to_string();
        } else if enf {
            tags[stable_i] = "ENF".to_string();
        } else if ena {
            tags[stable_i] = "ENA".to_string();
        }
    }

    tags
}

fn goalie_change_team_id(d0: Option<&Value>) -> String {
    let direct = val_to_str(d0.and_then(|x| x.get("team")).and_then(|t| t.get("id")))
        .trim()
        .to_string();
    if !direct.is_empty() {
        return direct;
    }
    if let Some(v) = get_ci(d0, &["teamId", "team_id", "goalieTeamId", "goalie_team_id"]) {
        let s = val_to_str(Some(v)).trim().to_string();
        if !s.is_empty() {
            return s;
        }
    }
    String::new()
}

fn get_ci<'a>(dct: Option<&'a Value>, candidates: &[&str]) -> Option<&'a Value> {
    let obj = dct?.as_object()?;
    let wants: HashSet<String> = candidates
        .iter()
        .map(|c| normalize_key(c).replace("__", "_"))
        .collect();
    for (k, v) in obj {
        if wants.contains(&normalize_key(k).replace("__", "_")) {
            return Some(v);
        }
    }
    None
}

fn has_meaningful(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::Object(m)) => {
            for kk in ["id", "playerId", "playerID", "name", "fullName"] {
                if let Some(val) = m.get(kk) {
                    if !val.is_null() && val != &Value::from(0) && val_to_str(Some(val)) != "" {
                        return true;
                    }
                }
            }
            !m.is_empty()
        }
        Some(Value::Array(a)) => !a.is_empty(),
        Some(other) => {
            let s = val_to_str(Some(other)).trim().to_lowercase();
            !matches!(s.as_str(), "" | "0" | "none" | "null")
        }
    }
}

fn goalie_identity(v: Option<&Value>) -> String {
    if !has_meaningful(v) {
        return String::new();
    }
    let v = v.unwrap();
    if let Some(m) = v.as_object() {
        for kk in ["id", "playerId", "playerID"] {
            if let Some(val) = m.get(kk) {
                let s = val_to_str(Some(val)).trim().to_string();
                if !s.is_empty() && s != "0" {
                    return format!("id:{s}");
                }
            }
        }
        let fn_s = val_to_str(m.get("firstName")).trim().to_string();
        let ln_s = val_to_str(m.get("lastName")).trim().to_string();
        let full = {
            let comb = format!("{fn_s} {ln_s}").trim().to_string();
            if !comb.is_empty() {
                comb
            } else {
                first_non_empty_str(&[m.get("fullName"), m.get("name")])
                    .trim()
                    .to_string()
            }
        };
        if !full.is_empty() {
            return format!("name:{}", full.to_lowercase());
        }
        let jn = first_non_empty_str(&[m.get("jerseyNumber"), m.get("jersey")])
            .trim()
            .to_string();
        if !jn.is_empty() {
            return format!("no:{jn}");
        }
        return String::new();
    }
    format!("raw:{}", val_to_str(Some(v)).trim().to_lowercase())
}

fn get_team_ids(game: &ScheduleGame) -> (String, String) {
    let mut home = game.home_team_id.trim().to_string();
    let mut away = game.away_team_id.trim().to_string();
    if home.is_empty() {
        home = extract_logo_id(&game.home_team_logo);
    }
    if away.is_empty() {
        away = extract_logo_id(&game.away_team_logo);
    }
    (home, away)
}

fn extract_logo_id(url: &str) -> String {
    let base = url.rsplit('/').next().unwrap_or("");
    let head = base.split('_').next().unwrap_or("");
    head.chars().filter(|c| c.is_ascii_digit()).collect()
}

fn key_for(ev: &Value) -> String {
    let d = ev.get("details");
    let period_id = match d.and_then(|x| x.get("period")) {
        Some(Value::Object(po)) => first_non_empty_str(&[po.get("id"), po.get("shortName")]),
        Some(other) => val_to_str(Some(other)),
        None => String::new(),
    };
    let t = val_to_str(d.and_then(|x| x.get("time")));
    format!("{period_id}|{t}")
}

fn period_index(d: Option<&Value>) -> i32 {
    let p = d.and_then(|x| x.get("period"));
    let s = match p {
        // Exact export_utils.py parity: when `period` is a dict, `export_utils.py`
        // reads `p.get('shortName')` only (so `shortName: null` on blocked_shot
        // becomes `""` -> fallback period index 1).
        Some(Value::Object(po)) => val_to_str(po.get("shortName")).to_uppercase(),
        Some(other) => val_to_str(Some(other)).to_uppercase(),
        None => String::new(),
    };
    match s.as_str() {
        "1" => 1,
        "2" => 2,
        "3" => 3,
        "4" | "OT" => 4,
        "SO" | "SHOOTOUT" => 5,
        other if other.starts_with("OT") => 4,
        other => other.parse::<i32>().unwrap_or(1),
    }
}

fn to_seconds(ts: &str) -> i32 {
    if ts.is_empty() {
        return 0;
    }
    let mut parts = ts.split(':');
    let mm = parts
        .next()
        .and_then(|p| p.trim().parse::<i32>().ok())
        .unwrap_or(0);
    let ss = parts
        .next()
        .and_then(|p| p.trim().parse::<i32>().ok())
        .unwrap_or(0);
    mm * 60 + ss
}

fn toi_to_seconds(v: &Value) -> Option<i32> {
    match v {
        Value::Null => None,
        Value::Number(n) => n.as_i64().map(|x| x as i32).or_else(|| n.as_f64().map(|x| x as i32)),
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                return None;
            }
            if let Some((m, sec)) = t.split_once(':') {
                let mm: i32 = m.trim().parse().ok()?;
                let ss: i32 = sec.trim().parse().ok()?;
                Some(mm * 60 + ss)
            } else {
                t.parse::<f64>().ok().map(|f| f as i32)
            }
        }
        _ => None,
    }
}

fn normalize_game_date(date: &str, full_date: &str) -> String {
    if !full_date.is_empty() {
        full_date.to_string()
    } else {
        date.to_string()
    }
}

fn normalize_key(s: &str) -> String {
    s.trim()
        .to_lowercase()
        .replace(' ', "_")
        .replace('-', "_")
}

fn prettify_event_label(k: &str) -> String {
    let kn = normalize_key(k);
    match kn.as_str() {
        "shot" => "Shot".to_string(),
        "goal" => "Goal".to_string(),
        "block" | "blocked_shot" => "Block".to_string(),
        "penalty" => "Penalty".to_string(),
        "so_goal" => "SO Goal".to_string(),
        "so_miss" => "SO Miss".to_string(),
        "hit" => "Hit".to_string(),
        "faceoff" => "Faceoff".to_string(),
        "giveaway" => "Giveaway".to_string(),
        "takeaway" => "Takeaway".to_string(),
        "stoppage" => "Stoppage".to_string(),
        "period_start" => "Period Start".to_string(),
        "period_end" => "Period End".to_string(),
        "shootout" => "Shootout".to_string(),
        other => other
            .replace('_', " ")
            .split_whitespace()
            .map(|w| {
                let mut chs = w.chars();
                match chs.next() {
                    None => String::new(),
                    Some(c) => c.to_uppercase().collect::<String>() + chs.as_str(),
                }
            })
            .collect::<Vec<_>>()
            .join(" "),
    }
}

fn resolve_team_color(
    team_name: &str,
    team_id: &str,
    by_name: &HashMap<String, String>,
    by_id: &HashMap<String, String>,
) -> String {
    if let Some(v) = by_name.get(team_name).filter(|s| !s.is_empty()) {
        return v.clone();
    }
    let tl = team_name.to_lowercase();
    for (k, v) in by_name {
        if !v.is_empty() && k.to_lowercase() == tl {
            return v.clone();
        }
    }
    let tf = fold_accents_lower(team_name);
    for (k, v) in by_name {
        if !v.is_empty() && fold_accents_lower(k) == tf {
            return v.clone();
        }
    }
    if !team_id.is_empty() {
        if let Some(v) = by_id.get(team_id).filter(|s| !s.is_empty()) {
            return v.clone();
        }
    }
    String::new()
}

fn fold_accents_lower(s: &str) -> String {
    s.nfd()
        .filter(|&ch| !is_combining_mark(ch))
        .flat_map(char::to_lowercase)
        .collect()
}

fn normalize_player_name(s: &str) -> String {
    fold_accents_lower(s)
        .replace(['\u{2019}', '\'', '-', '`'], " ")
        .trim()
        .to_string()
}

#[inline]
fn is_combining_mark(ch: char) -> bool {
    let cp = ch as u32;
    matches!(
        cp,
        0x0300..=0x036F
            | 0x1AB0..=0x1AFF
            | 0x1DC0..=0x1DFF
            | 0x20D0..=0x20FF
            | 0xFE20..=0xFE2F
    ) || unicode_normalization::char::canonical_combining_class(ch) != 0
}

fn boolish(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64() == Some(1),
        Some(Value::String(s)) => matches!(
            s.trim().to_lowercase().as_str(),
            "1" | "true" | "yes" | "y" | "t"
        ),
        _ => false,
    }
}

fn val_to_str(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(_) => String::new(),
    }
}

fn val_to_i32(v: &Value) -> Option<i32> {
    match v {
        Value::Number(n) => n.as_i64().map(|x| x as i32).or_else(|| n.as_f64().map(|x| x as i32)),
        Value::String(s) => s.trim().parse::<i32>().ok(),
        _ => None,
    }
}

fn val_to_f64(v: Option<&Value>) -> Option<f64> {
    match v {
        Some(Value::Number(n)) => n.as_f64().filter(|f| f.is_finite()),
        Some(Value::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                None
            } else {
                t.parse::<f64>().ok().filter(|f| f.is_finite())
            }
        }
        _ => None,
    }
}

fn first_non_empty_str(vals: &[Option<&Value>]) -> String {
    for v in vals {
        let s = val_to_str(*v);
        if !s.is_empty() {
            return s;
        }
    }
    String::new()
}

fn extract_player_no_name(obj: &Value) -> (String, String) {
    let no = first_non_empty_str(&[obj.get("jerseyNumber"), obj.get("id")]);
    let name = format!(
        "{} {}",
        val_to_str(obj.get("firstName")),
        val_to_str(obj.get("lastName"))
    )
    .trim()
    .to_string();
    (no, name)
}

fn first_array<'a>(d: Option<&'a Value>, keys: &[&str]) -> &'a [Value] {
    let Some(obj) = d.and_then(Value::as_object) else {
        return &[];
    };
    for k in keys {
        if let Some(arr) = obj.get(*k).and_then(Value::as_array) {
            if !arr.is_empty() {
                return arr.as_slice();
            }
        }
    }
    &[]
}

fn format_player_nos(arr: &[Value]) -> String {
    arr.iter()
        .filter_map(|p| {
            let s = if p.is_object() {
                first_non_empty_str(&[p.get("jerseyNumber"), p.get("id")])
            } else {
                val_to_str(Some(p))
            };
            if s.is_empty() { None } else { Some(s) }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn format_player_names(arr: &[Value]) -> String {
    arr.iter()
        .filter_map(|p| {
            let s = if p.is_object() {
                format!(
                    "{} {}",
                    val_to_str(p.get("firstName")),
                    val_to_str(p.get("lastName"))
                )
                .trim()
                .to_string()
            } else {
                val_to_str(Some(p)).trim().to_string()
            };
            if s.is_empty() { None } else { Some(s) }
        })
        .collect::<Vec<_>>()
        .join(" - ")
}

pub fn convert_x(xf: f64) -> String {
    format!("{:.1}", (xf - 300.0) / 300.0 * 100.0)
}

pub fn convert_y(yf: f64) -> String {
    format!("{:.1}", (yf - 150.0) / 150.0 * 42.5)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_game() -> ScheduleGame {
        ScheduleGame {
            date: "Nov 21, 2025".to_string(),
            full_date: "2025-11-21".to_string(),
            date_obj: None,
            season_year: "2025/2026".to_string(),
            season_state: "Regular Season".to_string(),
            away_team: "Montréal Victoire".to_string(),
            home_team: "Toronto Sceptres".to_string(),
            away_team_id: "3".to_string(),
            home_team_id: "6".to_string(),
            away_team_city: "Montréal".to_string(),
            home_team_city: "Toronto".to_string(),
            away_team_logo: "".to_string(),
            home_team_logo: "".to_string(),
            status: "Final".to_string(),
            away_score: "1".to_string(),
            home_score: "2".to_string(),
            game_id: "210".to_string(),
            venue: "Coca-Cola Coliseum".to_string(),
        }
    }

    fn sample_summary() -> Value {
        json!({
            "homeTeam": {
                "name": "Toronto Sceptres",
                "goalies": [{
                    "info": { "id": "100", "firstName": "Kristen", "lastName": "Campbell", "jerseyNumber": "33", "position": "G" },
                    "stats": { "timeOnIce": "60:00" }
                }],
                "skaters": [{
                    "info": { "id": "75", "firstName": "Sarah", "lastName": "Nurse", "jerseyNumber": "20", "position": "LW" },
                    "stats": { "timeOnIce": "18:30" }
                }]
            },
            "visitingTeam": {
                "name": "Montréal Victoire",
                "goalies": [{
                    "info": { "id": "30", "firstName": "Ann-Renée", "lastName": "Desbiens", "jerseyNumber": "30", "position": "G" },
                    "stats": { "timeOnIce": "58:45" }
                }],
                "skaters": [{
                    "info": { "id": "31", "firstName": "Marie-Philip", "lastName": "Poulin", "jerseyNumber": "29", "position": "C" },
                    "stats": { "timeOnIce": "21:10" }
                }]
            }
        })
    }

    #[test]
    fn test_generate_lineups_csv() {
        let game = sample_game();
        let summary = sample_summary();
        let by_name = HashMap::from([
            ("Toronto Sceptres".to_string(), "#0066CC".to_string()),
            ("Montreal Victoire".to_string(), "#8B1C31".to_string()), // accent-folded match
        ]);
        let by_id = HashMap::new();

        let csv = generate_lineups_csv(&game, &summary, &by_name, &by_id);
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines.len(), 5);
        assert_eq!(
            lines[0],
            "Number,Name,Line,Venue,Team,Team Color,Game ID,Date,Competition,Season,State,TOI"
        );
        assert_eq!(
            lines[1],
            "33,Kristen Campbell,G,Home,Toronto Sceptres,#0066CC,210,2025-11-21,PWHL,2025/2026,Regular Season,3600"
        );
        assert_eq!(
            lines[2],
            "20,Sarah Nurse,LW,Home,Toronto Sceptres,#0066CC,210,2025-11-21,PWHL,2025/2026,Regular Season,1110"
        );
        assert_eq!(
            lines[3],
            "30,Ann-Renée Desbiens,G,Away,Montréal Victoire,#8B1C31,210,2025-11-21,PWHL,2025/2026,Regular Season,3525"
        );
        assert_eq!(
            lines[4],
            "29,Marie-Philip Poulin,C,Away,Montréal Victoire,#8B1C31,210,2025-11-21,PWHL,2025/2026,Regular Season,1270"
        );
    }

    #[test]
    fn test_generate_pbp_csv_merge_penalty_and_empty_net() {
        let game = sample_game();
        let summary = sample_summary();
        let pbp = vec![
            // Penalty on Away (team 3) at 01:00 -> Home gets 5v4 PP
            json!({
                "event": "penalty",
                "details": {
                    "period": {"id": "1", "shortName": "1"},
                    "time": "01:00",
                    "againstTeam": {"id": "3"},
                    "takenBy": {"id": "31", "firstName": "Marie-Philip", "lastName": "Poulin", "jerseyNumber": "29"},
                    "minutes": 2
                }
            }),
            // Shot + Goal merge for Home (team 6) at 01:30 on PP (5v4) -> releases penalty!
            json!({
                "event": "shot",
                "details": {
                    "period": {"id": "1", "shortName": "1"},
                    "time": "01:30",
                    "shooterTeamId": "6",
                    "shooter": {"id": "75", "firstName": "Sarah", "lastName": "Nurse", "jerseyNumber": "20"},
                    "goalie": {"id": "30", "firstName": "Ann-Renée", "lastName": "Desbiens", "jerseyNumber": "30"},
                    "xLocation": 42,
                    "yLocation": 150
                }
            }),
            json!({
                "event": "goal",
                "details": {
                    "period": {"id": "1", "shortName": "1"},
                    "time": "01:30",
                    "team": {"id": "6"},
                    "scoredBy": {"id": "75", "firstName": "Sarah", "lastName": "Nurse", "jerseyNumber": "20"},
                    "properties": {"isPowerPlay": true}
                }
            }),
            // Away goalie pulled at 18:00 of period 3 -> Home shot at 18:30 is ENA with xG=1.0000 and blank goalie
            json!({
                "event": "goalie_change",
                "details": {
                    "period": {"id": "3", "shortName": "3"},
                    "time": "18:00",
                    "team": {"id": "3"},
                    "goalieComingOut": {"id": "30", "firstName": "Ann-Renée", "lastName": "Desbiens"}
                }
            }),
            json!({
                "event": "shot",
                "details": {
                    "period": {"id": "3", "shortName": "3"},
                    "time": "18:30",
                    "shooterTeamId": "6",
                    "shooter": {"id": "75", "firstName": "Sarah", "lastName": "Nurse", "jerseyNumber": "20"},
                    "goalie": {"id": "30", "firstName": "Ann-Renée", "lastName": "Desbiens", "jerseyNumber": "30"},
                    "xLocation": 100,
                    "yLocation": 150
                }
            }),
        ];

        let csv_text = generate_pbp_csv(&game, &pbp, Some(&summary), &HashMap::new(), &HashMap::new());
        let mut rdr = csv::Reader::from_reader(csv_text.as_bytes());
        assert_eq!(rdr.headers().unwrap().len(), 34);
        let rows: Vec<csv::StringRecord> = rdr.records().map(|r| r.unwrap()).collect();
        // 3 rows: penalty, merged goal (shot consumed!), empty-net shot (goalie_change filtered out)
        assert_eq!(rows.len(), 3);

        // Row 0: Penalty by Away at 5v5
        assert_eq!(&rows[0][2], "Penalty");
        assert_eq!(&rows[0][3], "Montréal Victoire");
        assert_eq!(&rows[0][9], "5v5");

        // Row 1: Merged Goal by Home on 5v4 PP, ScoreState = 0 before increment
        assert_eq!(&rows[1][2], "Goal");
        assert_eq!(&rows[1][3], "Toronto Sceptres");
        assert_eq!(&rows[1][9], "5v4");
        assert_eq!(&rows[1][11], "Sarah Nurse");
        assert_eq!(&rows[1][17], "Ann-Renée Desbiens");
        assert_eq!(&rows[1][24], "86.0"); // mirrored: 600-42=558 -> (258/300)*100 = 86.0
        assert_eq!(&rows[1][27], "0");
        assert!(!rows[1][26].is_empty());

        // Row 2: ENA shot by Home -> strength="ENA", xG="1.0000", goalie cleared, ScoreState="1"
        assert_eq!(&rows[2][2], "Shot");
        assert_eq!(&rows[2][9], "ENA");
        assert_eq!(&rows[2][16], "");
        assert_eq!(&rows[2][17], "");
        assert_eq!(&rows[2][26], "1.0000");
        assert_eq!(&rows[2][27], "1");
    }

    #[test]
    fn test_generate_pbp_csv_block_null_shortname_ot_parity() {
        let game = sample_game();
        let summary = sample_summary();
        let pbp = vec![
            // Regular OT shot (has shortName: "OT1") -> 3v3
            json!({
                "event": "shot",
                "details": {
                    "period": {"id": "4", "longName": "1st OT", "shortName": "OT1"},
                    "time": "3:47",
                    "shooterTeamId": "6",
                    "shooter": {"id": "75", "firstName": "Sarah", "lastName": "Nurse", "jerseyNumber": "20"},
                    "goalie": {"id": "30", "firstName": "Ann-Renée", "lastName": "Desbiens", "jerseyNumber": "30"},
                    "xLocation": 100,
                    "yLocation": 150
                }
            }),
            // HockeyTech blocked_shot has shortName: null -> matches export_utils.py period_index=1 -> 5v5
            json!({
                "event": "blocked_shot",
                "details": {
                    "period": {"id": "OT1", "longName": "1st OT", "shortName": null},
                    "time": "3:49",
                    "shooterTeamId": "6",
                    "shooter": {"id": "75", "firstName": "Sarah", "lastName": "Nurse", "jerseyNumber": "20"},
                    "goalie": {"id": "30", "firstName": "Ann-Renée", "lastName": "Desbiens", "jerseyNumber": "30"},
                    "xLocation": 120,
                    "yLocation": 150
                }
            }),
        ];
        let csv_text = generate_pbp_csv(&game, &pbp, Some(&summary), &HashMap::new(), &HashMap::new());
        let mut rdr = csv::Reader::from_reader(csv_text.as_bytes());
        let rows: Vec<csv::StringRecord> = rdr.records().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(&rows[0][7], "OT1");
        assert_eq!(&rows[0][9], "3v3");
        assert_eq!(&rows[1][2], "Block");
        assert_eq!(&rows[1][7], "OT1");
        assert_eq!(&rows[1][9], "5v5");
    }
}
