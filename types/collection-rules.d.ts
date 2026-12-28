interface BrowseCollection {id: number; name: string; photo_count?: number; offline_photo_count?: number; available_photo_count?: number; count_error?: string; visual_json?: string | null; has_visual?: boolean; collection_type?: string; rules_json?: string | null}
type BrowseRuleValue = string | number | boolean | (string | number)[] | null;
interface BrowseRule {mode?: string; rules?: BrowseRule[]; field?: string; op?: string; value?: BrowseRuleValue; value_label?: string}
interface BrowseRuleGroup extends BrowseRule {mode: string; rules: BrowseRule[]}
interface BrowseCollection {import_recorded_at?: string | null; capture_dates?: {first_day: string | null; last_day: string | null; undated: number}; can_add_photos?: boolean; rules?: string | BrowseRule | BrowseRule[]}
declare function escapeAttr(value: string | number): string;
interface Window {
  safeFetch<T>(url:string, options?:RequestInit, errorOptions?:{toast:boolean}):Promise<T>;
}
