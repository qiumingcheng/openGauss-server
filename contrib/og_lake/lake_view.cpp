/*
 * Write through a GV business view, keeping its public ACL and the original
 * read-side view rules. Physical access and admission checks on storage
 * objects live in lake_view_store.cpp.
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "access/heapam.h"
#include "access/tableam.h"
#include "access/lake_view.h"
#include "access/sysattr.h"
#include "access/transam.h"
#include "catalog/dependency.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_trigger.h"
#include "commands/extension.h"
#include "commands/trigger.h"
#include "executor/executor.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "parser/parsetree.h"
#include "rewrite/rewriteHandler.h"
#include "rewrite/rewriteManip.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "lake_view_store.h"

/* One combined trigger is the original local fixture. The GV layout has
 * one trigger per event. Never bypass a subset, a user trigger, or an
 * UPDATE OF trigger. The UUID is checked against table_info at execution. */
const char* LakeViewTriggerId(Relation view)
{
    TriggerDesc* desc = view->trigdesc;
    if (!desc || (desc->numtriggers != 1 && desc->numtriggers != 3))
        return NULL;
    const int events = TRIGGER_TYPE_INSERT | TRIGGER_TYPE_UPDATE | TRIGGER_TYPE_DELETE;
    const int flags = TRIGGER_TYPE_ROW | TRIGGER_TYPE_INSTEAD;
    Trigger* first = desc->triggers;
    int seen = 0;
    for (int i = 0; i < desc->numtriggers; ++i) {
        Trigger* t = &desc->triggers[i];
        int event = t->tgtype & events;
        if (t->tgtype != (flags | event) || t->tgenabled != TRIGGER_FIRES_ON_ORIGIN ||
            t->tgqual || t->tgnargs != 1 || t->tgnattr || t->tgfoid != first->tgfoid ||
            strcmp(t->tgargs[0], first->tgargs[0]) != 0 || (seen & event))
            return NULL;
        if (desc->numtriggers == 1) {
            if (strcmp(t->tgname, "gv_view_dml") != 0)
                return NULL;
        } else {
            const char* prefix = event == TRIGGER_TYPE_INSERT ? "i_trigger_" :
                event == TRIGGER_TYPE_UPDATE ? "u_trigger_" :
                event == TRIGGER_TYPE_DELETE ? "d_trigger_" : NULL;
            if (!prefix || strncmp(t->tgname, prefix, strlen(prefix)) != 0 ||
                strcmp(t->tgname + strlen(prefix), t->tgargs[0]) != 0)
                return NULL;
        }
        seen |= event;
    }
    if (seen != events)
        return NULL;
    Oid ext = get_extension_oid("og_lake_gv_view", true);
    if (!OidIsValid(ext) || getExtensionOfObject(ProcedureRelationId, first->tgfoid) != ext)
        return NULL;
    char* name = get_func_name(first->tgfoid);
    return name && strcmp(name, "gv_view_legacy_dml") == 0 ? first->tgargs[0] : NULL;
}

bool LakeViewTarget(Relation view)
{
#ifdef ENABLE_MULTIPLE_NODES
    return false;
#else
    return view && view->rd_rel->relkind == RELKIND_VIEW && u_sess->attr.attr_sql.enable_native_lake_dml &&
        u_sess->attr.attr_common.SessionReplicationRole != SESSION_REPLICATION_ROLE_REPLICA &&
        LakeViewTriggerId(view) != NULL;
#endif
}
