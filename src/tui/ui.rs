use ratatui::prelude::*;
use ratatui::widgets::*;

use crate::graph::types::*;
use crate::parser::artifacts::RunStatus;

use super::app::{App, AppMode, DbtRunState, NodeListEntry};
use super::graph_widget::GraphWidget;
use super::run_status::{status_color, status_label, status_symbol};

pub fn draw_ui(f: &mut Frame, app: &mut App) {
    // Main layout depends on whether node list panel is visible
    let main_chunks = if app.show_node_list {
        Layout::default()
            .direction(Direction::Horizontal)
            .constraints([
                Constraint::Percentage(20),
                Constraint::Percentage(50),
                Constraint::Percentage(30),
            ])
            .split(f.area())
    } else {
        Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(70), Constraint::Percentage(30)])
            .split(f.area())
    };

    let (graph_area, detail_area) = if app.show_node_list {
        draw_node_list(f, app, main_chunks[0]);
        (main_chunks[1], main_chunks[2])
    } else {
        (main_chunks[0], main_chunks[1])
    };

    // Left: graph + help bar
    let left_chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(3), Constraint::Length(3)])
        .split(graph_area);

    draw_graph(f, app, left_chunks[0]);
    draw_help_bar(f, app, left_chunks[1]);
    if app.show_sql_pane {
        // Split the detail area vertically: top = existing detail, bottom = SQL.
        let split = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
            .split(detail_area);
        draw_detail_panel(f, app, split[0]);
        draw_sql_pane(f, app, split[1]);
    } else {
        draw_detail_panel(f, app, detail_area);
    }
    if app.show_minimap {
        draw_minimap(f, app, left_chunks[0]);
    }

    // Draw overlays on top
    match app.mode {
        AppMode::RunMenu => draw_run_menu(f, app),
        AppMode::ContextMenu => draw_context_menu(f, app),
        AppMode::RunConfirm => draw_run_confirm(f, app),
        AppMode::RunOutput => draw_run_output(f, app),
        _ => {}
    }
}

fn draw_graph(f: &mut Frame, app: &mut App, area: Rect) {
    let block = Block::default()
        .borders(Borders::ALL)
        .title(" Lineage Graph ");
    let inner = block.inner(area);
    f.render_widget(block, area);
    app.last_graph_area = Some(inner);
    f.render_widget(GraphWidget::new(app), inner);
}

fn draw_node_list(f: &mut Frame, app: &mut App, area: Rect) {
    app.last_node_list_area = Some(area);

    let items: Vec<ListItem> = app
        .node_list_entries
        .iter()
        .map(|entry| match entry {
            NodeListEntry::GroupHeader(gi) => {
                let group = &app.node_groups[*gi];
                let is_collapsed = app.collapsed_groups.contains(&group.key);
                let arrow = if is_collapsed { "\u{25b8}" } else { "\u{25be}" };
                let label = format!("{} {} ({})", arrow, group.label, group.nodes.len());
                ListItem::new(label).style(Style::default().fg(Color::White).bold())
            }
            NodeListEntry::Node(idx) => {
                let node = &app.graph[*idx];
                let run_status = app.node_run_status(&node.unique_id);
                let sym = status_symbol(run_status);
                let color = status_color(run_status);
                let is_selected = app.selected_node == Some(*idx);

                let style = if is_selected {
                    Style::default().fg(Color::Black).bg(Color::White)
                } else {
                    Style::default().fg(color)
                };

                let display = node.display_name();
                let label = format!("   {} {}", sym, display);
                ListItem::new(label).style(style)
            }
        })
        .collect();

    let list = List::new(items)
        .block(Block::default().borders(Borders::ALL).title(" Nodes "))
        .highlight_style(Style::default().fg(Color::Black).bg(Color::White));

    f.render_stateful_widget(list, area, &mut app.node_list_state);
}

fn draw_detail_panel(f: &mut Frame, app: &App, area: Rect) {
    let block = Block::default().borders(Borders::ALL).title(" Details ");

    let inner = block.inner(area);
    f.render_widget(block, area);

    let Some(selected) = app.selected_node else {
        let text = Paragraph::new("No node selected.\nUse Tab to cycle nodes.");
        f.render_widget(text, inner);
        return;
    };

    let node = &app.graph[selected];
    let run_status = app.node_run_status(&node.unique_id);

    let mut lines = detail_basic_lines(node, run_status);
    lines.extend(detail_column_lineage_lines(app, node));
    lines.extend(detail_neighbors_lines(app, selected));
    lines.extend(detail_impact_lines(app, selected));

    let paragraph = Paragraph::new(lines).wrap(Wrap { trim: true });
    f.render_widget(paragraph, inner);
}

/// Build lines for basic node info: name, type, ID, file, status, timestamps, errors, description, columns
fn detail_basic_lines<'a>(node: &'a NodeData, run_status: &'a RunStatus) -> Vec<Line<'a>> {
    let mut lines = vec![
        Line::from(vec![
            Span::styled("Name: ", Style::default().bold()),
            Span::raw(&node.label),
        ]),
        Line::from(vec![
            Span::styled("Type: ", Style::default().bold()),
            Span::styled(
                node.node_type.label(),
                Style::default().fg(node_color(node.node_type)),
            ),
        ]),
        Line::from(vec![
            Span::styled("ID:   ", Style::default().bold()),
            Span::raw(&node.unique_id),
        ]),
    ];

    if let Some(path) = &node.file_path {
        lines.push(Line::from(vec![
            Span::styled("File: ", Style::default().bold()),
            Span::raw(path.display().to_string()),
        ]));
    }

    lines.push(Line::from(vec![
        Span::styled("Status: ", Style::default().bold()),
        Span::styled(
            status_label(run_status),
            Style::default().fg(status_color(run_status)),
        ),
    ]));

    match run_status {
        RunStatus::Success { completed_at } => {
            lines.push(Line::from(vec![
                Span::styled("Last run: ", Style::default().bold()),
                Span::raw(completed_at.format("%Y-%m-%d %H:%M:%S UTC").to_string()),
            ]));
        }
        RunStatus::Error {
            completed_at: Some(ts),
            message,
            ..
        } => {
            lines.push(Line::from(vec![
                Span::styled("Last run: ", Style::default().bold()),
                Span::raw(ts.format("%Y-%m-%d %H:%M:%S UTC").to_string()),
            ]));
            lines.push(Line::from(vec![
                Span::styled("Error: ", Style::default().bold().fg(Color::Red)),
                Span::raw(message.as_str()),
            ]));
        }
        RunStatus::Error {
            completed_at: None,
            message,
            ..
        } => {
            lines.push(Line::from(vec![
                Span::styled("Error: ", Style::default().bold().fg(Color::Red)),
                Span::raw(message.as_str()),
            ]));
        }
        RunStatus::Outdated { run_at, .. } => {
            lines.push(Line::from(vec![
                Span::styled("Last run: ", Style::default().bold()),
                Span::raw(run_at.format("%Y-%m-%d %H:%M:%S UTC").to_string()),
            ]));
        }
        _ => {}
    }

    if let Some(desc) = &node.description {
        lines.push(Line::from(""));
        lines.push(Line::from(vec![Span::styled(
            "Description:",
            Style::default().bold(),
        )]));
        lines.push(Line::from(desc.as_str()));
    }

    if !node.columns.is_empty() {
        lines.push(Line::from(""));
        lines.push(Line::from(vec![Span::styled(
            format!("Columns ({}):", node.columns.len()),
            Style::default().bold(),
        )]));
        for col in &node.columns {
            lines.push(Line::from(format!("  {}", col)));
        }
    }

    lines
}

/// Build column lineage lines (when enabled)
fn detail_column_lineage_lines<'a>(app: &'a App, node: &'a NodeData) -> Vec<Line<'a>> {
    let mut lines = Vec::new();
    if !app.show_column_lineage {
        return lines;
    }

    let col_edges = app.column_lineage.edges_for_target(&node.unique_id);
    if col_edges.is_empty() {
        return lines;
    }

    lines.push(Line::from(""));
    lines.push(Line::from(vec![Span::styled(
        format!("Column Lineage ({}):", col_edges.len()),
        Style::default().bold(),
    )]));
    for edge in &col_edges {
        let conf_color = match edge.confidence {
            crate::parser::column_lineage::ColumnConfidence::Direct => Color::Green,
            crate::parser::column_lineage::ColumnConfidence::Aliased => Color::Yellow,
            crate::parser::column_lineage::ColumnConfidence::Derived => Color::Magenta,
            crate::parser::column_lineage::ColumnConfidence::Star => Color::Cyan,
        };
        let source = if edge.source_column.is_empty() {
            edge.source_node.clone()
        } else {
            format!("{}.{}", edge.source_node, edge.source_column)
        };
        lines.push(Line::from(vec![
            Span::raw(format!("  {} ", edge.target_column)),
            Span::styled("\u{2190} ", Style::default().fg(Color::DarkGray)),
            Span::raw(format!("{} ", source)),
            Span::styled(
                format!("[{}]", edge.confidence.label()),
                Style::default().fg(conf_color),
            ),
        ]));
    }
    lines
}

/// Build upstream and downstream neighbor lines
fn detail_neighbors_lines(app: &App, selected: petgraph::stable_graph::NodeIndex) -> Vec<Line<'_>> {
    let mut lines = Vec::new();

    let upstream = app.upstream_of(selected);
    if !upstream.is_empty() {
        lines.push(Line::from(""));
        lines.push(Line::from(vec![Span::styled(
            "Upstream:",
            Style::default().bold(),
        )]));
        for up in &upstream {
            let n = &app.graph[*up];
            lines.push(Line::from(format!(
                "  {} ({})",
                n.label,
                n.node_type.label()
            )));
        }
    }

    let downstream = app.downstream_of(selected);
    if !downstream.is_empty() {
        lines.push(Line::from(""));
        lines.push(Line::from(vec![Span::styled(
            "Downstream:",
            Style::default().bold(),
        )]));
        for down in &downstream {
            let n = &app.graph[*down];
            lines.push(Line::from(format!(
                "  {} ({})",
                n.label,
                n.node_type.label()
            )));
        }
    }

    lines
}

/// Build impact analysis lines (when path highlighting is active)
fn detail_impact_lines(app: &App, selected: petgraph::stable_graph::NodeIndex) -> Vec<Line<'_>> {
    let mut lines = Vec::new();
    let Some(ref report) = app.impact_report else {
        return lines;
    };
    if app.path_highlight_source != Some(selected) {
        return lines;
    }

    let severity_color = match report.overall_severity {
        crate::graph::impact::ImpactSeverity::Critical => Color::Red,
        crate::graph::impact::ImpactSeverity::High => Color::LightRed,
        crate::graph::impact::ImpactSeverity::Medium => Color::Yellow,
        crate::graph::impact::ImpactSeverity::Low => Color::Green,
    };
    lines.push(Line::from(""));
    lines.push(Line::from(vec![Span::styled(
        "Impact Analysis:",
        Style::default().bold(),
    )]));
    lines.push(Line::from(vec![
        Span::styled("  Severity: ", Style::default().bold()),
        Span::styled(
            report.overall_severity.label(),
            Style::default().fg(severity_color),
        ),
    ]));
    lines.push(Line::from(format!(
        "  Affected: {} models, {} tests, {} exposures",
        report.affected_models, report.affected_tests, report.affected_exposures
    )));
    if report.longest_path_length > 0 {
        lines.push(Line::from(format!(
            "  Longest path: {} hops",
            report.longest_path_length
        )));
    }
    lines
}

/// Render the SQL viewer pane for the currently-selected node (key `v` toggle).
/// Reads `file_path` from disk on every frame; manifest-only nodes show a
/// hint that source SQL isn't available.
fn draw_sql_pane(f: &mut Frame, app: &App, area: Rect) {
    let block = Block::default()
        .borders(Borders::ALL)
        .title(Line::from(vec![
            Span::raw("SQL "),
            Span::styled("[v]", Style::default().fg(Color::DarkGray)),
        ]));
    let inner = block.inner(area);
    f.render_widget(block, area);

    let Some(idx) = app.selected_node else {
        let p = Paragraph::new("(no node selected)").style(Style::default().fg(Color::DarkGray));
        f.render_widget(p, inner);
        return;
    };
    let node = &app.graph[idx];
    let Some(rel) = node.file_path.as_ref() else {
        let p = Paragraph::new("(no file_path — manifest-only node, SQL not on disk)")
            .style(Style::default().fg(Color::DarkGray));
        f.render_widget(p, inner);
        return;
    };
    let abs = if rel.is_absolute() {
        rel.clone()
    } else {
        app.project_dir.join(rel)
    };
    let content = match std::fs::read_to_string(&abs) {
        Ok(c) => c,
        Err(e) => {
            let msg = format!("(read failed: {}: {})", abs.display(), e);
            let p = Paragraph::new(msg).style(Style::default().fg(Color::Red));
            f.render_widget(p, inner);
            return;
        }
    };
    let highlighted = highlight_sql(&content);
    let para = Paragraph::new(highlighted)
        .wrap(Wrap { trim: false })
        .scroll((0, 0));
    f.render_widget(para, inner);
}

/// Best-effort SQL syntax highlight using `syntect`. Falls back to plain text
/// if anything goes wrong (theme missing, unparseable, etc).
fn highlight_sql(sql: &str) -> Text<'static> {
    use syntect::easy::HighlightLines;
    use syntect::highlighting::{Style as SynStyle, ThemeSet};
    use syntect::parsing::SyntaxSet;
    use syntect::util::LinesWithEndings;

    let ps = SyntaxSet::load_defaults_newlines();
    let ts = ThemeSet::load_defaults();
    let syntax = match ps.find_syntax_by_extension("sql") {
        Some(s) => s,
        None => return Text::from(sql.to_string()),
    };
    let theme = match ts
        .themes
        .get("base16-ocean.dark")
        .or_else(|| ts.themes.values().next())
    {
        Some(t) => t,
        None => return Text::from(sql.to_string()),
    };
    let mut highlighter = HighlightLines::new(syntax, theme);

    let mut lines: Vec<Line<'static>> = Vec::new();
    for line in LinesWithEndings::from(sql) {
        let ranges: Vec<(SynStyle, &str)> =
            highlighter.highlight_line(line, &ps).unwrap_or_default();
        let spans: Vec<Span<'static>> = ranges
            .into_iter()
            .map(|(style, s)| {
                let color = Color::Rgb(style.foreground.r, style.foreground.g, style.foreground.b);
                let text = s.trim_end_matches('\n').to_string();
                Span::styled(text, Style::default().fg(color))
            })
            .collect();
        lines.push(Line::from(spans));
    }
    Text::from(lines)
}

/// Render a small ASCII minimap of the full graph in the top-right corner of
/// the graph area. One cell per node (best-effort: layout positions are
/// rescaled to a 16×6 grid). Toggle with key `m`.
fn draw_minimap(f: &mut Frame, app: &App, graph_area: Rect) {
    const W: u16 = 18;
    const H: u16 = 7;
    if graph_area.width < W + 2 || graph_area.height < H + 2 {
        return;
    }
    let area = Rect::new(
        graph_area.x + graph_area.width - W - 1,
        graph_area.y + 1,
        W,
        H,
    );

    // Compute world bounds from the existing layout. Each node's (layer, pos)
    // in `app.layout.positions` maps to a world cell via `node_world_center`.
    use super::graph_widget::node_world_center;
    let positions: Vec<(f32, f32)> = app
        .graph
        .node_indices()
        .filter_map(|i| {
            let (layer, pos) = app.layout.positions.get(&i).copied()?;
            let (x, y) = node_world_center(layer, pos, app.zoom);
            Some((x as f32, y as f32))
        })
        .collect();
    if positions.is_empty() {
        return;
    }
    let xs = positions.iter().map(|p| p.0);
    let ys = positions.iter().map(|p| p.1);
    let min_x = xs.clone().fold(f32::INFINITY, f32::min);
    let max_x = xs.fold(f32::NEG_INFINITY, f32::max);
    let min_y = ys.clone().fold(f32::INFINITY, f32::min);
    let max_y = ys.fold(f32::NEG_INFINITY, f32::max);
    let span_x = (max_x - min_x).max(1.0);
    let span_y = (max_y - min_y).max(1.0);

    // Initialize an H × W grid of blanks.
    let cols = W as usize - 2;
    let rows = H as usize - 2;
    let mut grid: Vec<Vec<char>> = vec![vec![' '; cols]; rows];

    for (x, y) in &positions {
        let nx = (((x - min_x) / span_x) * (cols.saturating_sub(1) as f32)).round() as usize;
        let ny = (((y - min_y) / span_y) * (rows.saturating_sub(1) as f32)).round() as usize;
        if let Some(row) = grid.get_mut(ny.min(rows - 1)) {
            if let Some(cell) = row.get_mut(nx.min(cols - 1)) {
                *cell = '·';
            }
        }
    }

    // Mark the selected node with `●`.
    if let Some(sel) = app.selected_node {
        if let Some(&(layer, pos)) = app.layout.positions.get(&sel) {
            let (sx, sy) = node_world_center(layer, pos, app.zoom);
            let nx =
                (((sx as f32 - min_x) / span_x) * (cols.saturating_sub(1) as f32)).round() as usize;
            let ny =
                (((sy as f32 - min_y) / span_y) * (rows.saturating_sub(1) as f32)).round() as usize;
            if let Some(row) = grid.get_mut(ny.min(rows - 1)) {
                if let Some(cell) = row.get_mut(nx.min(cols - 1)) {
                    *cell = '●';
                }
            }
        }
    }

    let lines: Vec<Line<'static>> = grid
        .into_iter()
        .map(|row| Line::from(row.into_iter().collect::<String>()))
        .collect();
    let para = Paragraph::new(Text::from(lines)).block(
        Block::default()
            .borders(Borders::ALL)
            .title(Line::from(vec![
                Span::raw("map "),
                Span::styled("[m]", Style::default().fg(Color::DarkGray)),
            ]))
            .style(Style::default().bg(Color::Reset)),
    );
    f.render_widget(Clear, area);
    f.render_widget(para, area);
}

fn draw_help_bar(f: &mut Frame, app: &App, area: Rect) {
    let text = match app.mode {
        AppMode::Normal => build_normal_help_text(app),
        AppMode::Search => {
            format!(
                " Search: {}_ | Tab: next result | Esc: cancel",
                app.search_query
            )
        }
        AppMode::RunMenu | AppMode::ContextMenu => {
            " r: run | u: +upstream | d: downstream+ | a: +all+ | t: test | Esc: cancel".to_string()
        }
        AppMode::RunConfirm => " y/Enter: execute | n/Esc: cancel".to_string(),
        AppMode::RunOutput => " j/k: scroll | G: bottom | Esc/q: close".to_string(),
        AppMode::Filter => {
            let mut help = String::from(
                " FILTER: m: models | s: sources | e: exposures | t: tests | d: seeds | 1: errored | 2: success | 3: never-run | 0: clear status | Esc: done",
            );
            if let Some(desc) = app.filter_description() {
                help.push_str(&format!(" | [{}]", desc));
            }
            help
        }
    };

    let style = match app.mode {
        AppMode::Normal => Style::default().bg(Color::DarkGray).fg(Color::White),
        AppMode::Search => Style::default().bg(Color::Blue).fg(Color::White),
        AppMode::RunMenu | AppMode::ContextMenu => {
            Style::default().bg(Color::Magenta).fg(Color::White)
        }
        AppMode::RunConfirm => Style::default().bg(Color::Yellow).fg(Color::Black),
        AppMode::RunOutput => Style::default().bg(Color::Cyan).fg(Color::Black),
        AppMode::Filter => Style::default().bg(Color::LightYellow).fg(Color::Black),
    };

    let help = Paragraph::new(text).style(style);
    f.render_widget(help, area);
}

/// Build the help text for Normal mode with conditional segments
fn build_normal_help_text(app: &App) -> String {
    let mut help = String::from(
        " hjkl/\u{2190}\u{2193}\u{2191}\u{2192}: navigate | HJKL: pan | +/-: zoom | Tab: cycle | /: search | n: nodes | f: filter | p: path | r: reset | x: run",
    );
    if app.show_node_list {
        help.push_str(" | c: collapse");
    }
    if app.has_run_output() {
        help.push_str(" | o: output");
    }
    if app.is_run_in_progress() {
        help.push_str(" | [running...]");
    }
    if let Some(desc) = app.filter_description() {
        help.push_str(&format!(" | [{}]", desc));
    }
    if !app.highlighted_path.is_empty() {
        help.push_str(" | [path]");
    }
    if app.show_column_lineage {
        help.push_str(" | [columns]");
    }
    help.push_str(" | C: columns | q: quit");
    help
}

fn draw_run_menu(f: &mut Frame, app: &mut App) {
    let area = f.area();
    let popup = centered_rect(42, 14, area);

    app.last_run_menu_area = Some(popup);

    let model_name = app
        .selected_node
        .map(|idx| app.graph[idx].label.as_str())
        .unwrap_or("?");

    let block = Block::default()
        .borders(Borders::ALL)
        .title(format!(" Run: {} ", model_name))
        .border_style(Style::default().fg(Color::Magenta));

    let hover = app.menu_hover_index;
    let text = vec![
        Line::from(""),
        menu_item_line("  r", "  dbt run (this model)", hover == Some(0)),
        menu_item_line("  u", "  dbt run +upstream", hover == Some(1)),
        menu_item_line("  d", "  dbt run downstream+", hover == Some(2)),
        menu_item_line("  a", "  dbt run +all+", hover == Some(3)),
        menu_item_line("  t", "  dbt test", hover == Some(4)),
        Line::from(""),
        Line::from(Span::styled(
            "  Esc to cancel",
            Style::default().fg(Color::DarkGray),
        )),
    ];

    let paragraph = Paragraph::new(text).block(block);
    f.render_widget(Clear, popup);
    f.render_widget(paragraph, popup);
}

fn draw_context_menu(f: &mut Frame, app: &mut App) {
    let Some((mx, my)) = app.context_menu_pos else {
        return;
    };

    let menu_width: u16 = 30;
    let menu_height: u16 = 10;
    let area = f.area();

    // Clamp position so menu stays on screen
    let x = mx.min(area.x + area.width.saturating_sub(menu_width));
    let y = my.min(area.y + area.height.saturating_sub(menu_height));

    let popup = Rect {
        x,
        y,
        width: menu_width.min(area.width),
        height: menu_height.min(area.height),
    };

    app.last_context_menu_area = Some(popup);

    let model_name = app
        .selected_node
        .map(|idx| app.graph[idx].label.as_str())
        .unwrap_or("?");

    let block = Block::default()
        .borders(Borders::ALL)
        .title(format!(" {} ", model_name))
        .border_style(Style::default().fg(Color::Magenta));

    let hover = app.menu_hover_index;
    let text = vec![
        menu_item_line(" r", "  dbt run", hover == Some(0)),
        menu_item_line(" u", "  dbt run +upstream", hover == Some(1)),
        menu_item_line(" d", "  dbt run downstream+", hover == Some(2)),
        menu_item_line(" a", "  dbt run +all+", hover == Some(3)),
        menu_item_line(" t", "  dbt test", hover == Some(4)),
        Line::from(""),
        Line::from(Span::styled(
            " Esc to close",
            Style::default().fg(Color::DarkGray),
        )),
    ];

    let paragraph = Paragraph::new(text).block(block);
    f.render_widget(Clear, popup);
    f.render_widget(paragraph, popup);
}

fn draw_run_confirm(f: &mut Frame, app: &mut App) {
    let area = f.area();
    let popup = centered_rect(60, 8, area);

    app.last_confirm_area = Some(popup);

    let command_str = app
        .pending_run
        .as_ref()
        .map(|r| r.display_command())
        .unwrap_or_else(|| "???".to_string());

    let block = Block::default()
        .borders(Borders::ALL)
        .title(" Confirm ")
        .border_style(Style::default().fg(Color::Yellow));

    let exec_style = if app.confirm_hover == Some(true) {
        Style::default().bold().fg(Color::Black).bg(Color::Green)
    } else {
        Style::default().bold().fg(Color::Green)
    };
    let cancel_style = if app.confirm_hover == Some(false) {
        Style::default().bold().fg(Color::Black).bg(Color::Red)
    } else {
        Style::default().bold().fg(Color::Red)
    };

    let text = vec![
        Line::from(""),
        Line::from("  Execute this command?"),
        Line::from(""),
        Line::from(Span::styled(
            format!("  $ {}", command_str),
            Style::default().bold().fg(Color::Cyan),
        )),
        Line::from(""),
        Line::from(vec![
            Span::raw("  "),
            Span::styled(" Execute (y) ", exec_style),
            Span::raw("  "),
            Span::styled(" Cancel (n) ", cancel_style),
        ]),
    ];

    let paragraph = Paragraph::new(text).block(block);
    f.render_widget(Clear, popup);
    f.render_widget(paragraph, popup);
}

fn draw_run_output(f: &mut Frame, app: &App) {
    let area = f.area();
    // Full-screen overlay with 2-cell margin
    let popup = Rect {
        x: area.x + 2,
        y: area.y + 1,
        width: area.width.saturating_sub(4),
        height: area.height.saturating_sub(2),
    };

    let (lines, is_running, success) = match &app.run_state {
        DbtRunState::Running { output_lines, .. } => (output_lines, true, false),
        DbtRunState::Finished {
            output_lines,
            success,
        } => (output_lines, false, *success),
        DbtRunState::Idle => return,
    };

    let border_color = if is_running {
        Color::Yellow
    } else if success {
        Color::Green
    } else {
        Color::Red
    };

    let title = if is_running {
        " dbt (running...) "
    } else if success {
        " dbt (success) "
    } else {
        " dbt (failed) "
    };

    let block = Block::default()
        .borders(Borders::ALL)
        .title(title)
        .border_style(Style::default().fg(border_color));

    let inner = block.inner(popup);
    let visible_height = inner.height as usize;

    // Clamp scroll
    let max_scroll = lines.len().saturating_sub(visible_height);
    let scroll = app.run_output_scroll.min(max_scroll);

    let text_lines: Vec<Line> = lines
        .iter()
        .skip(scroll)
        .take(visible_height)
        .map(|l| Line::from(l.as_str()))
        .collect();

    let paragraph = Paragraph::new(text_lines).block(block);
    f.render_widget(Clear, popup);
    f.render_widget(paragraph, popup);
}

/// Build a single menu item line with optional hover highlight.
fn menu_item_line<'a>(key: &'a str, desc: &'a str, hovered: bool) -> Line<'a> {
    let line = Line::from(vec![
        Span::styled(key, Style::default().bold().fg(Color::Yellow)),
        Span::raw(desc),
    ]);
    if hovered {
        line.style(Style::default().bg(Color::DarkGray))
    } else {
        line
    }
}

fn centered_rect(width: u16, height: u16, area: Rect) -> Rect {
    let x = area.x + (area.width.saturating_sub(width)) / 2;
    let y = area.y + (area.height.saturating_sub(height)) / 2;
    Rect {
        x,
        y,
        width: width.min(area.width),
        height: height.min(area.height),
    }
}

fn node_color(node_type: NodeType) -> Color {
    match node_type {
        NodeType::Model => Color::Blue,
        NodeType::Source => Color::Green,
        NodeType::Seed => Color::Yellow,
        NodeType::Snapshot => Color::Magenta,
        NodeType::Test => Color::Cyan,
        NodeType::Exposure => Color::Red,
        NodeType::Phantom => Color::DarkGray,
        NodeType::SemanticModel => Color::LightBlue,
        NodeType::Metric => Color::LightRed,
        NodeType::SavedQuery => Color::LightMagenta,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_color_all_types() {
        assert_eq!(node_color(NodeType::Model), Color::Blue);
        assert_eq!(node_color(NodeType::Source), Color::Green);
        assert_eq!(node_color(NodeType::Seed), Color::Yellow);
        assert_eq!(node_color(NodeType::Snapshot), Color::Magenta);
        assert_eq!(node_color(NodeType::Test), Color::Cyan);
        assert_eq!(node_color(NodeType::Exposure), Color::Red);
        assert_eq!(node_color(NodeType::Phantom), Color::DarkGray);
    }

    #[test]
    fn test_centered_rect() {
        let area = Rect::new(0, 0, 100, 50);
        let popup = centered_rect(40, 20, area);
        assert_eq!(popup.width, 40);
        assert_eq!(popup.height, 20);
        assert_eq!(popup.x, 30);
        assert_eq!(popup.y, 15);
    }

    #[test]
    fn test_centered_rect_larger_than_area() {
        let area = Rect::new(0, 0, 30, 10);
        let popup = centered_rect(50, 20, area);
        // Should clamp to area dimensions
        assert_eq!(popup.width, 30);
        assert_eq!(popup.height, 10);
    }

    #[test]
    fn test_menu_item_line_normal() {
        let line = menu_item_line("  r", "  dbt run", false);
        // Just verify it returns a Line without panicking
        assert_eq!(line.spans.len(), 2);
    }

    #[test]
    fn test_menu_item_line_hovered() {
        let line = menu_item_line("  r", "  dbt run", true);
        assert_eq!(line.spans.len(), 2);
        // Hovered lines have a background style
        assert_eq!(line.style.bg, Some(Color::DarkGray));
    }
}
