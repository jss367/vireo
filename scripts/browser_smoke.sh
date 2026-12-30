#!/usr/bin/env bash
# Keep the PR worker, hosted fallback and Mac release check on the same journeys.
# Usage: browser_smoke.sh ENGINE [K/N], where K/N runs one of N slices.
set -euo pipefail
shard=${2:-1/1}
common=(
  tests/e2e/test_library_catalog_changes.py
  tests/e2e/test_library_edit_order.py
  tests/e2e/test_library_filter_transitions.py
  tests/e2e/test_library_image_loading.py
  tests/e2e/test_library_job_settings.py::test_custom_export_restores_applied_fields_and_time_without_date
  tests/e2e/test_library_job_settings.py::test_export_ignores_preview_from_closed_dialog
  tests/e2e/test_library_job_settings.py::test_export_waits_for_presets_after_failure_and_reopen
  tests/e2e/test_library_layout.py
  tests/e2e/test_library_navigation.py::test_view_arrows_and_clear_controls_share_browser_history
  tests/e2e/test_library_scroll.py::test_inspect_one_card_tail_waits_for_previous_and_keeps_offline_rows
  tests/e2e/test_library_scroll.py::test_keyboard_steps_past_a_loading_edge_and_outlives_slow_detail
  tests/e2e/test_library_scroll.py::test_linked_photo_keeps_offset_when_filters_come_off_quickly
  tests/e2e/test_library_scroll.py::test_loading_stack_above_viewport_preserves_visible_row
  tests/e2e/test_library_selection_changes.py
  tests/e2e/test_library_stack_changes.py
  tests/e2e/test_library_toolbar.py::test_back_and_forward_step_through_panel_actions_one_at_a_time
  tests/e2e/test_library_toolbar.py::test_each_quick_filter_narrows_the_expression_and_comes_off_cleanly
  tests/e2e/test_library_recovery.py
  tests/e2e/test_library_continuity.py
  tests/e2e/test_library_scroll.py::test_scroll_up_after_reverse_sort_keeps_anchored_photo
  tests/e2e/test_library_scroll.py::test_earlier_results_count_cards_when_stacked
  tests/e2e/test_library_round_trips.py
  tests/e2e/test_library_scroll.py::test_editor_follows_the_entire_filtered_order
  tests/e2e/test_library_interactions.py
  tests/e2e/test_library_browse_parity.py
  tests/e2e/test_library_photo_actions.py
  tests/e2e/test_library_scroll.py::test_inspection_crosses_a_page_boundary_and_rejects_a_stale_step
  tests/e2e/test_library_scroll.py::test_inspector_returns_to_unrendered_photo_after_deletion
  tests/e2e/test_library_scroll.py::test_library_photo_link_locates_a_later_page_without_loading_intermediate_pages
  tests/e2e/test_dialog_accessibility.py
  tests/e2e/test_browse_panel_retry.py
  tests/e2e/test_jobs_polling.py
  tests/e2e/test_review_photo_actions.py
  tests/e2e/test_desktop_controls.py
  tests/e2e/test_export_custom_settings.py::test_native_export_folder_selection_and_cancel
  tests/e2e/test_export_custom_settings.py::test_native_export_picker_failure_opens_folder_browser
  tests/e2e/test_external_navigation.py::test_native_dialog_options_for_multiple_folders_and_filtered_files
  tests/e2e/test_import_page.py::test_copy_mode_with_no_preview_run_sends_no_selection_fields
)
case "$1" in
  chromium)
    tests=(
      @tools/linux-qa/smoke.txt
      tests/e2e/test_navigation.py::test_navbar_links_navigate_to_import
      tests/e2e/test_pipeline.py::test_pipeline_page_loads_with_stages
      tests/e2e/test_review.py::test_review_page_loads_with_predictions
      tests/e2e/test_browse_single_select.py::test_single_click_reveals_batch_bar
      tests/e2e/test_browse_lightbox.py::test_browse_lightbox_arrows_navigate
      tests/e2e/test_settings.py::test_settings_system_info_renders
      tests/e2e/test_browser_security.py::test_browser_transport_authenticates_internal_mutations
    )
    ;;
  webkit)
    # WebKit rejects a leaving page's requests earlier than Chromium.
    tests=(tests/e2e/test_unreachable_notice.py)
    ;;
  *) exit 2 ;;
esac
# Measure warm navigation alone, without tracing, retries or competing workers.
# The first slice does this and the last one measures memory.
if [[ "${shard%/*}" == 1 ]]; then
  PYTEST_ADDOPTS='' python -m pytest -o addopts='' -q -s tests/e2e/test_library_viewer_performance.py \
    --browser "$1" --timeout=90 --timeout-method=thread
fi
python -m pytest -o addopts='' -q "${tests[@]}" "${common[@]}" --browser "$1" --shard "$shard" \
  --timeout=90 --timeout-method=thread \
  --tracing=retain-on-failure --screenshot=only-on-failure --reruns 2 --reruns-delay 1
# Keep traces and other browser workers out of the memory measurements.
if [[ "${shard%/*}" == "${shard#*/}" ]]; then
  PYTEST_ADDOPTS='' python -m pytest -o addopts='' -q -s tests/e2e/test_library_viewer_memory.py \
    --browser "$1" --timeout=120 --timeout-method=thread
fi
