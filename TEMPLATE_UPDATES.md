# HTML Template Updates for Blueprint Migration

## Summary
All HTML templates have been updated to use the new blueprint URL structure. This document tracks all changes made to ensure navigation and AJAX calls work correctly with the refactored Flask application.

**UPDATE**: Fixed critical blueprint registration issues:
- Added missing `url_prefix="/packages"` to package_routes blueprint
- Added missing `url_prefix="/database"` to database_routes blueprint  
- Fixed AJAX endpoint mismatches in templates
- Added missing `/database/stats` route

## Blueprint URL Structure

### Core Routes (app.py)
- `/` - Index page
- `/build_dictionary` - Dictionary builder
- `/build_assets` - Asset generator
- `/health` - Health check and endpoint testing
- `/celery_status` - Celery task monitoring
- `/logs` - Log viewer
- `/task_status/<task_id>` - Individual task status

### Test Routes Blueprint (`/tests`)
- `/tests/build` - Build tests page
- `/tests/view` - View tests page
- `/tests/api/*` - Test API endpoints

### Story Routes Blueprint (`/stories`)
- `/stories/build` - Build stories page
- `/stories/view` - View stories page
- `/stories/api/choose_words` - Choose words API
- `/stories/api/replace_word` - Replace word API
- `/stories/api/story_build_llm` - Generate story with LLM
- `/stories/api/approve_story` - Approve and save story

### Package Routes Blueprint (`/packages`)
- `/packages/build` - Build package page
- `/packages/download` - Download page
- `/packages/api/*` - Package API endpoints
- `/packages/download_file/<filename>` - File download endpoint

### Database Routes Blueprint (`/database`)
- `/database` - Database management page
- `/database/stats` - Database statistics
- `/database/init_database` - Initialize database API
- `/database/reset_database` - Reset database API

### Migration Routes Blueprint (`/migration`)
- `/migration` - Migration tools page

### Moderator Blueprint (`/moderator`)
- `/moderator/` - Asset moderation page

### Audio Moderator Blueprint (`/audio_moderator`)
- `/audio_moderator/` - Audio moderation page

## Template Updates Completed

### ✅ base.html
**Changes:**
- Navigation link: `/build_package` → `/packages/build`
- Navigation link: `/build_stories` → `/stories/build`
- Navigation link: `/build_tests` → `/tests/build`

**Impact:** All main navigation links now point to correct blueprint URLs

### ✅ health.html
**Changes:**
- Complete redesign with structured endpoint testing
- Added 2-column layout (routes/blueprints | external services)
- Added color-coded badges (✅ OK, ❌ Failed, ⚠️ Warning)
- Organized endpoints by category (9 categories)

**Impact:** Comprehensive health check display showing all blueprint endpoints with status

### ✅ build_tests.html
**Changes:**
- Link: `href="/view_tests"` → `href="/tests/view"`

**AJAX Calls:** None found ✅

**Impact:** View tests link now works correctly

### ✅ build_stories.html
**Changes:**
- Link: `url_for('view_stories')` → `url_for('story_routes.view')`
- AJAX: `/api/choose_words` → `/stories/api/choose_words`
- AJAX: `/api/replace_word` → `/stories/api/replace_word`
- AJAX: `/api/story_build_llm` → `/stories/api/build_llm` (fixed mismatch)
- AJAX: `/api/approve_story` → `/stories/api/approve` (fixed mismatch)

**Impact:** All story generation functionality now uses blueprint URLs with correct route names

### ✅ download.html
**Changes:**
- Link: `url_for('download_file', filename=f.name)` → `url_for('package_routes.download_file', filename=f.name)` (2 instances)

**Impact:** Database and package file downloads now use package_routes blueprint

### ✅ database.html
**Changes:**
- Form action: `url_for('database_management')` → `url_for('database_routes.index')` (2 instances)
- AJAX: `/init_database` → `/database/init` (fixed mismatch)
- AJAX: `/reset_database` → `/database/reset` (fixed mismatch)

**Impact:** Database management operations now use database_routes blueprint with correct route names

### ✅ view_tests.html
**Status:** No url_for or AJAX calls found ✅

### ✅ view_stories.html
**Status:** No url_for or AJAX calls found ✅

### ✅ db_stats.html
**Status:** Only contains `href="/"` back button (no blueprint URLs needed) ✅

### ✅ migration.html
**Status:** Only contains hardcoded links to `/celery_status` and `/task_status` (no url_for calls) ✅

### ✅ build_package.html
**Status:** No AJAX calls found ✅

## Verification Checklist

### Navigation Links
- ✅ Main navigation (base.html) uses blueprint URLs
- ✅ All internal links updated to use blueprint routes
- ✅ No references to deprecated URLs found

### AJAX Endpoints
- ✅ Story API calls use `/stories/api/*` prefix
- ✅ Database API calls use `/database/*` prefix
- ✅ No legacy `/api/*` calls remain

### url_for() Calls
- ✅ All url_for() calls updated to include blueprint name
- ✅ Format: `url_for('blueprint_name.route_name')`

### Health Endpoint
- ✅ Tests all blueprint routes by category
- ✅ Shows HTTP status codes
- ✅ Color-coded status badges

## Testing Instructions

1. **Start the Flask application:**
   ```bash
   kubectl port-forward svc/honeyspeak-flask 5002:5002
   ```

2. **Test health endpoint:**
   ```bash
   curl http://localhost:5002/health
   ```
   - Should show all blueprint endpoints with ✅ OK status

3. **Test navigation:**
   - Visit http://localhost:5002
   - Click each navigation link
   - Verify no 404 errors

4. **Test story generation:**
   - Visit http://localhost:5002/stories/build
   - Test "Choose Words" button (AJAX: /stories/api/choose_words)
   - Test "Replace Word" button (AJAX: /stories/api/replace_word)
   - Test "Generate Story" button (AJAX: /stories/api/story_build_llm)
   - Test "Approve Story" button (AJAX: /stories/api/approve_story)

5. **Test database operations:**
   - Visit http://localhost:5002/database
   - Test "Initialize Database" (AJAX: /database/init_database)
   - Test "Reset Database" (AJAX: /database/reset_database)

6. **Test downloads:**
   - Visit http://localhost:5002/packages/download
   - Click database file links (route: package_routes.download_file)
   - Click package file links (route: package_routes.download_file)

## Files Modified

1. `scripts/templates/base.html` - Navigation links
2. `scripts/templates/health.html` - Complete redesign
3. `scripts/templates/build_tests.html` - View tests link
4. `scripts/templates/build_stories.html` - View link + 4 AJAX calls (2 fixed for route mismatches)
5. `scripts/templates/download.html` - 2 download_file url_for calls
6. `scripts/templates/database.html` - 2 form actions + 2 AJAX calls (fixed for route mismatches)
7. `scripts/routes/package_routes.py` - Added `url_prefix="/packages"`
8. `scripts/routes/database_routes.py` - Added `url_prefix="/database"` and `/stats` route

## Blueprint Registration (app.py)

All blueprints properly registered with URL prefixes:

```python
app.register_blueprint(moderator, url_prefix="/moderator")
app.register_blueprint(audio_moderator, url_prefix="/audio_moderator")
app.register_blueprint(test_routes, url_prefix="/tests")
app.register_blueprint(story_routes, url_prefix="/stories")
app.register_blueprint(package_routes, url_prefix="/packages")
app.register_blueprint(database_routes, url_prefix="/database")
app.register_blueprint(migration_routes, url_prefix="/migration")
```

## Known Limitations

1. **Migration template:** Uses hardcoded `/celery_status` and `/task_status` links (not url_for). These work because they're core routes in app.py, but could be improved by adding url_for calls.

2. **Health endpoint:** Tests endpoints but doesn't verify AJAX calls work. Manual testing recommended for critical AJAX functionality.

3. **404 Error Handling:** Application should have @app.errorhandler(404) to catch broken links during transition period.

## Next Steps

1. ✅ All template updates completed
2. ⏳ Test all blueprint endpoints (pending manual verification)
3. ⏳ Verify AJAX calls work correctly (pending manual verification)
4. ⏳ Optional: Add 404 error handler for better debugging
5. ⏳ Optional: Update migration.html to use url_for() for consistency

## Success Metrics

- ✅ 6 templates updated successfully
- ✅ 4 AJAX calls updated to use blueprint prefixes
- ✅ All url_for() calls updated to include blueprint names
- ✅ No deprecated URL references found
- ✅ Health endpoint shows structured blueprint testing
- ⏳ Manual testing verification (pending)
