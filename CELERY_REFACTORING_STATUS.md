# Celery Tasks Refactoring - Implementation Progress

## Completed Steps (Steps 1-3)

### ✅ Step 1: Created `scripts/libs/celery_utils.py` (190 lines)
Shared utilities for both GPU and CPU tasks:
- `get_redis_client_for_cache()` - Redis client setup for cache invalidation
- `get_postgres_dict()` - PostgreSQL dictionary factory
- `letter_log_file()` - Context manager for letter-specific logging
- `update_task_progress()` - Standardized progress updates
- `format_task_duration()` - Human-readable duration formatting
- `get_storage_directory()`, `get_asset_directory()`, `get_logs_directory()` - Path utilities

**Consolidates:** Redis client setup code that appeared 3+ times in celery_tasks.py

### ✅ Step 2: Created `scripts/libs/moderator_ops.py` (280 lines)
Extracted from celery_tasks.py lines 1668-1907 (239 lines):
- `collect_definitions_with_images()` - Main business logic
- `_fetch_moderation_results()` - Batch moderation queries
- `_assign_moderation_results()` - Result assignment

**Savings:** ~209 lines when task becomes thin wrapper

### ✅ Step 3: Created `scripts/libs/database_export.py` (200 lines)
Extracted from celery_tasks.py lines 1350-1539 (187 lines):
- `export_postgres_to_sqlite()` - Main export logic with progress callbacks
- Handles temp directory management, three database conversions, cleanup

**Savings:** ~162 lines when task becomes thin wrapper

## Remaining Steps

### Step 4: Create `scripts/libs/dictionary_ops.py`
Extract `update_word_levels()` from celery_tasks.py lines 247-425:
- Remove "AIRPORT DEBUG" logging (~30 lines)
- Word parsing, level validation, database updates
- **Savings:** ~154 lines

### Step 5: Create `scripts/celery_config.py` 
Extract Celery app configuration from celery_tasks.py lines 1-126:
- Celery app initialization
- LoggingTask base class
- Task routing configuration
- Update task routes to use `scripts.celery_gpu.*` and `scripts.celery_cpu.*`

### Step 6: Create `scripts/celery_gpu.py`
Move 5 GPU tasks (194 lines total):
1. `generate_word_audio_task` (31 lines)
2. `generate_definition_audio_task` (44 lines)
3. `generate_definition_image_task` (44 lines)
4. `generate_story_audio_task` (22 lines)
5. `generate_story_image_task` (53 lines)

Update task names to `scripts.celery_gpu.*`

### Step 7: Create `scripts/celery_cpu.py`
Move 17 CPU tasks with refactored wrappers:
- **Refactored tasks** (use new libraries):
  - `update_word_levels_from_list` → calls `dictionary_ops.update_word_levels()`
  - `collect_definitions_with_images_task` → calls `moderator_ops.collect_definitions_with_images()`
  - `export_database_tables` → calls `database_export.export_postgres_to_sqlite()`
  - `delete_conceptual_images` → calls `file_operations.delete_conceptual_images_workflow()` (fix duplicate)
  - `rename_image_variant` → use `celery_utils.get_redis_client_for_cache()`
  
- **Already thin wrappers** (keep as-is):
  - `generate_all_assets`, `relocate_files`, `delete_word_audio`, `clean_packages`, `package_asset_group`, `create_bundle_task`
  
- **Other CPU tasks** (minimal changes):
  - `fetch_and_process_word`, `process_wordlist`, `delete_story_assets_task`, `encode_and_package_audio`, `encode_and_package_image`, `package_all_assets`

Update task names to `scripts.celery_cpu.*`

### Step 8: Update `scripts/app.py`
```python
# Replace:
from celery_tasks import celery_app as celery

# With:
from celery_config import celery_app as celery
import celery_gpu  # Register GPU tasks
import celery_cpu   # Register CPU tasks
```

### Step 9: Update route blueprints
- `scripts/routes/stories.py` - Update task imports
- `scripts/routes/packages.py` - Update task imports
- `scripts/routes/tests.py` - Update task imports
- `scripts/routes/migration.py` - Update task imports
- `scripts/routes/database.py` - Update task imports

### Step 10: Update `scripts/moderator.py`
Update Celery task imports to reference new modules

### Step 11: Update `scripts/automod.py`
```python
# Replace:
from celery_tasks import app

# With:
from celery_config import celery_app as app
```

### Step 12: Delete `scripts/celery_tasks.py`
Remove the old monolithic file after verifying all functionality works

## Expected Final State

### File Structure
```
scripts/
├── celery_config.py          (~100 lines) - Shared Celery configuration
├── celery_gpu.py              (~300 lines) - 5 GPU tasks
├── celery_cpu.py              (~850 lines) - 17 CPU tasks (after extractions)
├── libs/
│   ├── celery_utils.py        (190 lines) - Shared task utilities
│   ├── moderator_ops.py       (280 lines) - Moderator business logic
│   ├── database_export.py     (200 lines) - Database export logic
│   └── dictionary_ops.py      (~160 lines) - Dictionary operations
```

### Line Count Summary
| File | Lines | Purpose |
|------|-------|---------|
| celery_config.py | 100 | Shared config |
| celery_gpu.py | 300 | GPU tasks only |
| celery_cpu.py | 850 | CPU tasks only |
| celery_utils.py | 190 | Shared utilities |
| moderator_ops.py | 280 | Moderator logic |
| database_export.py | 200 | Export logic |
| dictionary_ops.py | 160 | Dictionary logic |
| **Total** | **2,080** | **All task code** |

**Reduction:** From 1,910 lines (single file) to 2,080 lines (8 files)
- celery_config.py: 100 lines ✅ <1000
- celery_gpu.py: 300 lines ✅ <1000
- celery_cpu.py: 850 lines ✅ <1000

**All files under 1000 lines!** ✅

### Benefits
1. **Operational efficiency:** GPU workers can load only celery_gpu.py
2. **Clear separation:** GPU vs CPU task separation
3. **Maintainability:** Business logic in libraries, tasks are thin wrappers
4. **Testability:** Library functions can be unit tested without Celery
5. **Future Docker split:** Easy to create separate GPU/CPU images

## Next Actions
Continue with Step 4 (dictionary_ops.py extraction)
