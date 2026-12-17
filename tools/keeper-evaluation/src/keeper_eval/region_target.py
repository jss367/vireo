"""Bind evidence to the application's selected region, not an unknown detector rendition."""
from pathlib import Path

from .manifest import file_digest
from .source_formats import source_kind_for_path

LEGACY_PIXEL_RECIPE = 'upright-rgb-embedded-jpeg-or-raster-v1'
PIXEL_RECIPE = 'upright-rgb-app-color-raster-or-embedded-jpeg-v2'
TARGET = 'native-evidence-normalized-box-v2'
LEGACY_TARGET = 'application-subject-analysis-jpeg-first-normalized-box-v1'
LEGACY_RECIPE_FILES = ('subject_analysis.py', 'image_loader.py', 'focus_crop.py')
APP_RECIPE_FILES = (*LEGACY_RECIPE_FILES, 'masking.py')


def recipe_files(manifest):
    return APP_RECIPE_FILES if manifest.get('region_target') == TARGET else LEGACY_RECIPE_FILES


def region_contract(manifest):
    target = manifest.get('region_target', LEGACY_TARGET)
    if manifest['pixel_recipe'] not in {PIXEL_RECIPE, LEGACY_PIXEL_RECIPE} or target not in (TARGET, LEGACY_TARGET):
        raise ValueError('Unsupported region target; original detector-input pixels are not reconstructable from legacy boxes')
    for sample in manifest['samples']:
        if source_kind_for_path(sample['source_path']) != sample['source_kind']:
            raise ValueError('Frozen source kind does not match the application extension recipe')
        if sample['pixel_recipe'] != manifest['pixel_recipe']:
            raise ValueError('Sample pixel recipe differs from the frozen bundle recipe')
        if manifest['pixel_recipe'] == LEGACY_PIXEL_RECIPE and sample['source_kind'] != 'original_embedded_jpeg':
            raise ValueError('Legacy raster color recipe is not verified; recurate supported originals without relabeling old pixels')
        width, height = sample['decoded_dimensions']
        if (sample['source_kind'] == 'original_embedded_jpeg' and max(width, height) < 1024):
            raise ValueError('Embedded JPEG cannot meet the 1024px minimum for region evidence')
        catalog = sample['catalog_dimensions']
        if all(catalog):
            expected = max(catalog) / min(catalog)
            actual = max(width, height) / min(width, height)
            if abs(actual / expected - 1) > .02:
                raise ValueError('Application source-raster geometry guard rejects this aspect mismatch; no inferred detector transform')
    contract = {
        'name': target, 'pixel_recipe': manifest['pixel_recipe'],
        'coordinates': 'stored upright unedited normalized xywh applied to the decoded raster',
        'application_input': 'subject_analysis.analyze_detection JPEG-first load_image max_size=1024',
        'evidence_region': 'native unresampled bounding box; floor left/top and ceil right/bottom',
        'detector_input_rendition': 'unknown; no geometric equivalence to original inference pixels claimed',
        'measurement_limit': 'same selected region geometry, not app resized pixels or SAM mask measurements',
    }

    # Existing profile hashes bind the original description byte for byte.
    if target == TARGET:
        contract.update(
            application_input='subject_analysis.analyze_detection uses render_proxy with longest_edge=1024 and RAW_DECODE_ALIGNED',
            measurement_limit='Native evidence uses stored box coordinates. An embedded JPEG may differ in framing and pixels '
                              'from the aligned application render. No equivalence to its mask or measurements is claimed.',
        )
    return contract


def freeze_region_target(manifest, application_code):
    contract = region_contract(manifest)
    root = Path(application_code).resolve()
    return {'contract': contract, 'application_source_sha256': {name: file_digest(root / name) for name in recipe_files(manifest)}}
