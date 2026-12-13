package inter2ohdm;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.text.ParseException;
import java.text.SimpleDateFormat;

import util.DB;
import util.OHDM_DB;
import util.Parameter;
import util.SQLStatementQueue;

/**
 * Created by thsc on 01.07.2017.
 * This class performs the update process.
 * It's assumed that two intermediate databases exists.
 * One contains a previous import (called intermediate). The
 * other one contains a new import (called update).
 * New and changed data are moved into IntermediateDB and from there
 * the current OSM-state is imported into OHDM
 */
public class OHDMUpdateInter {
    private static final String GEOMETRY_CHANGED_TAG = "geom_changed";
    private static final String OBJECT_CHANGED_TAG = "object_changed";
    private static final String OBJECT_NEW_TAG = "object_new";
    public static void main(String args[]) throws IOException, SQLException {

        if(args.length != 4) {
            System.err.println("parameter required: " +
                    "intermediate, " +
                    "update_intermediate, " +
                    "ohdm, " +
                    "update-date-string (yyyy-mm-dd)");
            System.exit(1);
        }

        String interDBParameterFile = args[0];
        String updateDBParameterFile = args[1];
        String ohdmParameterFile = args[2];

        String updateDateString;
        SimpleDateFormat simpleDateFormat = new SimpleDateFormat("yyyy-MM-dd");
        simpleDateFormat.setLenient(false);

        // The snapshot date is required and must be a real yyyy-MM-dd date.
        try {
            if (!args[3].matches("\\d{4}-\\d{2}-\\d{2}")) {
                throw new ParseException("expected yyyy-MM-dd", 0);
            }
            simpleDateFormat.parse(args[3]);
        } catch (ParseException e) {
            System.err.println("wrong date format: " + args[3]);
            System.err.println("parameter required: " +
                    "intermediate, " +
                    "update_intermediate, " +
                    "ohdm, " +
                    "update-date-string (yyyy-mm-dd)");
            System.exit(1);
        }

        // passed test - string is ok
        updateDateString = args[3];

        Parameter interDBParameters = new Parameter(interDBParameterFile);
        Parameter updateDBParameters = new Parameter(updateDBParameterFile);
        Parameter ohdmParameter = new Parameter(ohdmParameterFile);

        // note: all must be in same database - most probably in different schemas
        String interDBName = interDBParameters.getdbName();

        if(!( interDBName.equalsIgnoreCase(updateDBParameters.getdbName()) &&
                interDBName.equalsIgnoreCase(ohdmParameter.getdbName())
            )) {
            System.err.println("intermediate, update and ohdm must be in same" +
                    "database (not necessarily same schema)");
            System.exit(1);

        }

        SQLStatementQueue sqlInterUpdate = new SQLStatementQueue(interDBParameters);

        SQLStatementQueue sqlOHDM = new SQLStatementQueue(ohdmParameter);

        String interSchema = interDBParameters.getSchema();
        String updateSchema = updateDBParameters.getSchema();
        String ohdmSchema = ohdmParameter.getSchema();

        try {
            // Start update process in intermediate

            // Add deleted flags to existing membership tables. New schemas already have these columns.
            sqlInterUpdate.append("ALTER TABLE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes ADD COLUMN IF NOT EXISTS deleted boolean NOT NULL DEFAULT false");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("ALTER TABLE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember ADD COLUMN IF NOT EXISTS deleted boolean NOT NULL DEFAULT false");
            sqlInterUpdate.forceExecute();

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                                   setup.. reset all flags                                                  //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            // Entity flags are recalculated for this snapshot; previously deleted membership rows are retained.
            System.out.print("reset flags in intermediate.nodes");
            // NODES
            /*
            update interSchema.nodes
            set valid = false, deleted = false, geom_changed = false, object_changed = false;
            */
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes set valid = false");
            sqlInterUpdate.append(", deleted = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS
            System.out.print("reset flags in intermediate.ways");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways set valid = false");
            sqlInterUpdate.append(", deleted = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // RELATIONS
            System.out.print("reset flags in intermediate.relations");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations set valid = false");
            sqlInterUpdate.append(", deleted = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" = false, ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: entity flags reset; previously deleted membership rows remain marked; UpdateDB is unchanged.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                                 mark tags as still valid in intermediate                                   //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        /*
        Mark entities as valid when the osm_id exists in both databases and the OSM timestamp is identical.
        This treats the timestamp as the indicator that the imported entity content is unchanged.

        update interSchema.nodes set valid = true
        where osm_id in (
            select old.osm_id
            from interSchema.nodes as old,
                 updateSchema.nodes as new
            where old.tstamp = new.tstamp
              and old.osm_id = new.osm_id
        );
        */
            System.out.print("set valid flag in intermediate for unchanged nodes");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes set valid = true where ");
            sqlInterUpdate.append("osm_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes as new where old.tstamp = new.tstamp AND old.osm_id = new.osm_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS
            System.out.print("set valid flag intermediate for unchanged ways");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways set valid = true where ");
            sqlInterUpdate.append("osm_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways as new where old.tstamp = new.tstamp AND old.osm_id = new.osm_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // RELATIONS
            System.out.print("set valid flag intermediate for unchanged relations");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations set valid = true where ");
            sqlInterUpdate.append("osm_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations as new where old.tstamp = new.tstamp AND old.osm_id = new.osm_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");


////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                       mark deleted entities in intermediate                                                //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////
            /*
            Find entities which exist in IntermediateDB but not in the complete current
            OSM snapshot in UpdateDB. Keep their rows and memberships for the later OHDM steps.
            */

            // NODES
            System.out.print("mark deleted nodes as deleted in intermediate");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes AS old SET deleted = true WHERE NOT EXISTS (SELECT 1 FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes AS current WHERE current.osm_id = old.osm_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS
            System.out.print("mark deleted ways as deleted in intermediate");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways AS old SET deleted = true WHERE NOT EXISTS (SELECT 1 FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways AS current WHERE current.osm_id = old.osm_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // RELATIONS
            System.out.print("mark deleted relations as deleted in intermediate");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations AS old SET deleted = true WHERE NOT EXISTS (SELECT 1 FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations AS current WHERE current.osm_id = old.osm_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: deleted entities remain in IntermediateDB with their old OHDM IDs and memberships.
            // UpdateDB is unchanged.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                       Remove unchanged entities from update db                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            System.out.print("remove unchanged nodes from update db");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes where osm_id IN (");
            sqlInterUpdate.append("select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes where valid = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            System.out.print("remove unchanged ways from update db");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways where osm_id IN (");
            sqlInterUpdate.append("select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways where valid = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            System.out.print("remove unchanged relations from update db");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations where osm_id IN (");
            sqlInterUpdate.append("select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations where valid = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: unchanged entries removed from update database. Intermediate still contains deleted
            // entities as well as unchanged/current entities; deleted rows are not physically removed.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                       mark changes in geometries and in entities                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            // NODES - geometry change
            /*
            update interSchema.nodes set geom_changed = true
            where osm_id in (
                select old.osm_id
                from interSchema.nodes as old,
                     updateSchema.nodes as new
                where old.osm_id = new.osm_id
                  and (old.longitude != new.longitude or old.latitude != new.latitude)
            );
             */
            System.out.print("mark nodes in intermediate with changed geometry. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes set ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes as new where old.osm_id = new.osm_id AND (old.longitude IS DISTINCT FROM new.longitude OR old.latitude IS DISTINCT FROM new.latitude))");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS indirectly affected by a changed or deleted node

            /*
            update interSchema.ways set geom_changed = true
            where osm_id in (
                select wn.way_id
                from (select osm_id, deleted, geom_changed
                      from interSchema.nodes) as n,
                     (select way_id, node_id
                      from interSchema.waynodes) as wn
                where (n.deleted or n.geom_changed)
                  and n.osm_id = wn.node_id
            );
            */
            // mark indirectly changed ways as result of related nodes
            System.out.print("mark geometry change in intermediate ways as result of geometry change (or deletion) of related node. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways set ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select wn.way_id from ");
            sqlInterUpdate.append("(select osm_id, deleted, " );
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes) as n,");
            sqlInterUpdate.append("(select  way_id, node_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes) as wn");
            sqlInterUpdate.append(" where wn.deleted = false AND (n.deleted OR n.");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(") AND n.osm_id = wn.node_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // mark indirectly changed relations as result of related nodes
            System.out.print("mark geometry change in intermediate relations as result of geometry change (or deletion) of related node. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations set ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select rm.relation_id from ");
            sqlInterUpdate.append("(select osm_id, deleted, " );
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes) as n,");
            sqlInterUpdate.append("(select  relation_id, node_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember) as rm");
            sqlInterUpdate.append(" where rm.deleted = false AND (n.deleted OR n.");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(") AND n.osm_id = rm.node_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS
            System.out.print("mark ways in intermediate with changed geometry. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways set ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways as new where old.osm_id = new.osm_id AND old.node_ids IS DISTINCT FROM new.node_ids)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // mark indirectly changed relations as result of related ways
            System.out.print("mark geometry change in relations as result of geometry change (or deletion) of related way. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations set ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select rm.relation_id from ");
            sqlInterUpdate.append("(select osm_id, deleted, " );
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways) as w,");
            sqlInterUpdate.append("(select  relation_id, way_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember) as rm");
            sqlInterUpdate.append(" where rm.deleted = false AND (w.deleted OR w.");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(") AND w.osm_id = rm.way_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // RELATIONS
            System.out.print("mark relations in intermediate with changed geometry. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations set ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations as new where old.osm_id = new.osm_id AND old.member_ids IS DISTINCT FROM new.member_ids)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Propagate relation geometry changes through all levels of nested relations.

            /*
            WITH RECURSIVE affected_relations(osm_id) AS
                (SELECT osm_id FROM interSchema.relations
                WHERE deleted = true OR geom_changed = true
                UNION
                SELECT rm.relation_id FROM interSchema.relationmember AS rm
                INNER JOIN affected_relations AS affected
                ON rm.member_rel_id = affected.osm_id WHERE rm.deleted = false)
            UPDATE interSchema.relations AS parent
            SET geom_changed = true WHERE parent.deleted = false
                AND parent.geom_changed = false
                AND parent.osm_id IN (SELECT osm_id FROM affected_relations)
            */

            // There is a good explanation of WITH RECURSIVE here:
            // https://builtin.com/data-science/recursive-sql (last accessed: 7th of December 2026)
            //
            // short explanation of the query in my own words:
            // First of all, we select every relation, whos geometry changed or got deleted
            // we include the result of that base query in our first recursive query (after the UNION) with the name: affected_relations
            // so now in the first recursive query we select the parent-relations from relationmember of the relations we got as a result from the base query
            // In our second recursive query we take those first-level parent-relations and select the parent-relations from relationmember of those.
            // And so on and so forth, till the result we get is empty. Then we concatenate every result we got (from the base query and all the resursive queries)
            // with UNION (no duplicates, because we dont need those).
            // When we now update the relations in intermediate, they have to neither be deleted nor their geometry has to be changed
            // and if they are in the chain of results we got from the recursion, than that means somewhere in their own chain of relations, there was a relation
            // that was changed and therefore we mark this parent-relation as also changed.
            // To summarize: We propagate from changed relations up the ladder in relationmember to parent-relations in the hierarchy to mark their geometry as changed.
            System.out.print("mark geometry change in relations as result of geometry change (or deletion) of related relation. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append("WITH RECURSIVE affected_relations(osm_id) AS (");
            sqlInterUpdate.append("SELECT osm_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations WHERE deleted = true OR ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true UNION SELECT rm.relation_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember AS rm INNER JOIN affected_relations AS affected ");
            sqlInterUpdate.append("ON rm.member_rel_id = affected.osm_id WHERE rm.deleted = false) ");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations AS parent SET ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = true WHERE parent.deleted = false AND parent.");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(" = false AND parent.osm_id IN (SELECT osm_id FROM affected_relations)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: geometries changed directly or indirectly marked; deleted entities and old memberships
            // still remain in intermediate; update database unchanged.


////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                 retain deleted entities and mark their memberships                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            // mark waynodes deleted, whose nodes or ways are deleted
            System.out.print("mark memberships of deleted nodes and ways");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes AS link SET deleted = true WHERE link.deleted = false AND (");
            sqlInterUpdate.append("link.way_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways WHERE deleted = true) OR link.node_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes WHERE deleted = true))");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember AS link SET deleted = true WHERE link.deleted = false AND (");
            sqlInterUpdate.append("link.relation_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations WHERE deleted = true) OR link.node_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes WHERE deleted = true) OR link.way_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways WHERE deleted = true) OR link.member_rel_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations WHERE deleted = true))");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: deleted entities and affected memberships remain in IntermediateDB with deleted = true.
            // UpdateDB is unchanged.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                              mark entities with changed object                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            // NODES - object changes
            /*
            update interSchema.nodes set object_changed = true
            where osm_id in (
                select old.osm_id
                from interSchema.nodes as old,
                     updateSchema.nodes as new
                where old.osm_id = new.osm_id
                  and old.serializedtags != new.serializedtags
            );
             */
            System.out.print("mark nodes in intermediate which objects has changed by setting flag " + OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes as new where old.osm_id = new.osm_id AND (");
            sqlInterUpdate.append("old.serializedtags IS DISTINCT FROM new.serializedtags OR ");
            sqlInterUpdate.append("old.classcode IS DISTINCT FROM new.classcode OR ");
            sqlInterUpdate.append("old.otherclasscodes IS DISTINCT FROM new.otherclasscodes OR ");
            sqlInterUpdate.append("old.has_name IS DISTINCT FROM new.has_name))");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS
            System.out.print("mark ways in intermediate which objects has changed by setting flag " + OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways as new where old.osm_id = new.osm_id AND (");
            sqlInterUpdate.append("old.serializedtags IS DISTINCT FROM new.serializedtags OR ");
            sqlInterUpdate.append("old.classcode IS DISTINCT FROM new.classcode OR ");
            sqlInterUpdate.append("old.otherclasscodes IS DISTINCT FROM new.otherclasscodes OR ");
            sqlInterUpdate.append("old.has_name IS DISTINCT FROM new.has_name))");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // RELATIONS
            System.out.print("mark relations in intermediate which objects has changed by setting flag " + OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" = true where osm_id IN (");
            sqlInterUpdate.append("select old.osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations as old, ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations as new where old.osm_id = new.osm_id AND (");
            sqlInterUpdate.append("old.serializedtags IS DISTINCT FROM new.serializedtags OR ");
            sqlInterUpdate.append("old.classcode IS DISTINCT FROM new.classcode OR ");
            sqlInterUpdate.append("old.otherclasscodes IS DISTINCT FROM new.otherclasscodes OR ");
            sqlInterUpdate.append("old.has_name IS DISTINCT FROM new.has_name))");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: changed objects marked in intermediate; deleted entity rows remain flagged there.
            // Update database is unchanged.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                       distinguish new and changed entities in update db                                    //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            // Initially mark every remaining entry in the update database as new.

            // NODES
            System.out.print("reset new flag in update.nodes");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = true");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS
            System.out.print("reset new flag in update.ways");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = true");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // RELATIONS
            System.out.print("reset new flag in update.relations");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = true");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Any entity already present in IntermediateDB is not new, even if its timestamp
            // changed without a detected attribute or geometry change.
            //
            // Nodes
            System.out.print("set new flag to false for existing nodes");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false where osm_id IN (select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Ways
            System.out.print("set new flag to false for existing ways");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false where osm_id IN (select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Relations
            System.out.print("set new flag to false for existing relations");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false where osm_id IN (select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: UpdateDB entries are marked new or existing; IntermediateDB change and deletion flags remain set.

            /*
             * Current state after comparing IntermediateDB with the imported update snapshot:
             * - valid: the entity's OSM timestamp matches the previous version.
             * - deleted: the entity was absent from the imported update snapshot. Its row
             *   remains in IntermediateDB for the later OHDM update.
             * - geom_changed: the geometry changed directly or indirectly, for example
             *   because a node or member changed.
             * - object_changed: imported object attributes changed (tags, class codes,
             *   or name status).
             *
             * UpdateDB contains new or changed entities; unchanged entities have been
             * removed from update. Updated memberships for changed or new ways and relations are
             * available there as well.
             */

            ////// Add new OSM entities to IntermediateDB //////
            System.out.print("insert new nodes from update into intermediate");
            sqlInterUpdate.append("INSERT INTO ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes (osm_id, tstamp, classcode, otherclasscodes, serializedtags, ");
            sqlInterUpdate.append("longitude, latitude, geom_changed, object_changed, deleted, object_new, has_name, valid) ");
            sqlInterUpdate.append("SELECT new.osm_id, new.tstamp, new.classcode, new.otherclasscodes, new.serializedtags, ");
            sqlInterUpdate.append("new.longitude, new.latitude, false, false, false, true, new.has_name, false FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes AS new WHERE new.object_new = true AND NOT EXISTS (SELECT 1 FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes AS old WHERE old.osm_id = new.osm_id)");
            sqlInterUpdate.forceExecute();

            System.out.print("insert new ways from update into intermediate");
            sqlInterUpdate.append("INSERT INTO ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways (osm_id, tstamp, classcode, otherclasscodes, serializedtags, node_ids, ");
            sqlInterUpdate.append("geom_changed, object_changed, deleted, object_new, has_name, valid) ");
            sqlInterUpdate.append("SELECT new.osm_id, new.tstamp, new.classcode, new.otherclasscodes, new.serializedtags, ");
            sqlInterUpdate.append("new.node_ids, false, false, false, true, new.has_name, false FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways AS new WHERE new.object_new = true AND NOT EXISTS (SELECT 1 FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways AS old WHERE old.osm_id = new.osm_id)");
            sqlInterUpdate.forceExecute();

            System.out.print("insert new relations from update into intermediate");
            sqlInterUpdate.append("INSERT INTO ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations (osm_id, tstamp, classcode, otherclasscodes, serializedtags, member_ids, ");
            sqlInterUpdate.append("geom_changed, object_changed, deleted, object_new, has_name, valid) ");
            sqlInterUpdate.append("SELECT new.osm_id, new.tstamp, new.classcode, new.otherclasscodes, new.serializedtags, ");
            sqlInterUpdate.append("new.member_ids, false, false, false, true, new.has_name, false FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations AS new WHERE new.object_new = true AND NOT EXISTS (SELECT 1 FROM ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations AS old WHERE old.osm_id = new.osm_id)");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            ////// Synchronize changes from update to intermediate //////
            // Synchronize all object attributes that define the imported OHDM object from update to intermediate.
            System.out.print("update changed object attributes in intermediate");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes AS old SET serializedtags = new.serializedtags, ");
            sqlInterUpdate.append("classcode = new.classcode, otherclasscodes = new.otherclasscodes, ");
            sqlInterUpdate.append("has_name = new.has_name FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes AS new WHERE old.osm_id = new.osm_id AND old.object_changed = true");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways AS old SET serializedtags = new.serializedtags, ");
            sqlInterUpdate.append("classcode = new.classcode, otherclasscodes = new.otherclasscodes, ");
            sqlInterUpdate.append("has_name = new.has_name FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways AS new WHERE old.osm_id = new.osm_id AND old.object_changed = true");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations AS old SET serializedtags = new.serializedtags, ");
            sqlInterUpdate.append("classcode = new.classcode, otherclasscodes = new.otherclasscodes, ");
            sqlInterUpdate.append("has_name = new.has_name FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations AS new WHERE old.osm_id = new.osm_id AND old.object_changed = true");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Synchronize all geometry object attributes that define the imported geometry object from update to intermediate.
            System.out.print("update changed geometry source columns in intermediate");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes AS old SET longitude = new.longitude, latitude = new.latitude FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes AS new WHERE old.osm_id = new.osm_id AND old.geom_changed = true");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways AS old SET node_ids = new.node_ids FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways AS new WHERE old.osm_id = new.osm_id AND old.geom_changed = true");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations AS old SET member_ids = new.member_ids FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations AS new WHERE old.osm_id = new.osm_id AND old.geom_changed = true");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // The update tables contain only new or timestamp-changed elements:
            // refresh timestamps even when the imported attributes themselves are identical.
            System.out.print("refresh timestamps in intermediate");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes AS old SET tstamp = new.tstamp FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes AS new WHERE old.osm_id = new.osm_id");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways AS old SET tstamp = new.tstamp FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways AS new WHERE old.osm_id = new.osm_id");
            sqlInterUpdate.forceExecute();

            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations AS old SET tstamp = new.tstamp FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations AS new WHERE old.osm_id = new.osm_id");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            //// replace the old waynodes with the changed and add the new waynodes ////
            // Retain old memberships for OHDM closure (set deleted = true)
            System.out.print("mark old waynode memberships as deleted");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes AS old SET deleted = true WHERE old.deleted = false AND old.way_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways)");
            sqlInterUpdate.forceExecute();

            // append current members as active rows
            sqlInterUpdate.append("INSERT INTO ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes (way_id, node_id, deleted) SELECT source.way_id, source.node_id, false FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".waynodes AS source INNER JOIN ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways AS changed ON changed.osm_id = source.way_id");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok");


            //// replace the old relationmembers with the changed and add the new relationmembers ////
            // Retain prior relation memberships for OHDM closure (set deleted = true)
            System.out.print("mark old relation-member links as deleted");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember AS old SET deleted = true WHERE old.deleted = false AND old.relation_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations)");
            sqlInterUpdate.forceExecute();

            // append current members as active rows
            sqlInterUpdate.append("INSERT INTO ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember (relation_id, node_id, way_id, member_rel_id, role, deleted) ");
            sqlInterUpdate.append("SELECT source.relation_id, source.node_id, source.way_id, ");
            sqlInterUpdate.append("source.member_rel_id, source.role, false FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relationmember AS source INNER JOIN ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations AS changed ON changed.osm_id = source.relation_id");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok; old rows are marked deleted and current rows are active");

            /*
            After this step, IntermediateDB represents the imported current OSM snapshot:
            - Current nodes, ways, relations and their current memberships are stored in IntermediateDB.
            - Entities and memberships absent from the snapshot remain stored with deleted = true;
              rows with deleted = false describe the current OSM data.
            - UpdateDB was used to compare and transfer the snapshot and is no longer needed for the
              subsequent OHDM update, which can use IntermediateDB alone.

            This assumes UpdateDB contains a complete current OSM snapshot, not only a change diff.
            New entities do not have OHDM IDs until they are imported into OHDM.
            */

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         import changes into OHDM                                           //
///////////////////////////////////////////////////////////////////////////////////////////////////////////////

            ////// Extend validity of unchanged entities //////
            System.out.println("extend validity of unchanged OHDM geometry links");
            appendValidUntilUpdate(sqlInterUpdate, ohdmSchema, interSchema, "nodes", updateDateString);
            sqlInterUpdate.forceExecute();
            appendValidUntilUpdate(sqlInterUpdate, ohdmSchema, interSchema, "ways", updateDateString);
            sqlInterUpdate.forceExecute();
            appendValidUntilUpdate(sqlInterUpdate, ohdmSchema, interSchema, "relations", updateDateString);
            sqlInterUpdate.forceExecute();

            try (Connection sourceConnection = DB.createConnection(interDBParameters);
                 Connection targetConnection = DB.createConnection(ohdmParameter)) {
                IntermediateDB intermediateDB = new IntermediateDB(sourceConnection, interSchema);
                SQLStatementQueue sourceQueue = DB.createSQLStatementQueue(sourceConnection, interDBParameters);

                OHDMImporter importer = new OHDMImporter(
                        intermediateDB,
                        updateDateString,
                        sourceConnection,
                        targetConnection,
                        interSchema,
                        ohdmSchema,
                        sqlInterUpdate
                );

                OSMExtractor extractor = new OSMExtractor(sourceConnection, interSchema, importer, 10000);

                ////// Import new entities in dependency order //////
                System.out.println("import new nodes");
                extractor.processNewNodes(sourceQueue, false);
                importer.forceExecute();

                System.out.println("import new ways");
                extractor.processNewWays(sourceQueue, false);
                importer.forceExecute();

                System.out.println("import new relations");
                extractor.processNewRelations(sourceQueue, false);
                importer.forceExecute();
            }


        /*
         * Noch nicht implementierte Teile des Imports von IntermediateDB nach OHDM
         *
         * Implementiert:
         * - Der OSM-Export-Tag wird als Pflichtparameter übergeben und für alle neuen Links verwendet.
         * - valid_until wird für unveränderte Geometrie-Links aller drei Entity-Typen verlängert.
         * - Neue Nodes, Ways und Relations werden in Abhängigkeitsreihenfolge importiert.
         *
         * Noch nicht implementiert:
         * - Geänderte Geometrien/Objekte werden noch nicht nach OHDM übertragen.
         *   OHDMImporter.updateValidity ist derzeit leer; insbesondere fehlen das Schließen alter
         *   Versionen und die Berechnung des valid_since-Datums.
         * - Neue verschachtelte Relationsmitgliedschaften werden vom Importer zunächst mit der OSM-ID
         *   referenziert; die dafür vorgesehene Nachbearbeitung postProcessGGTable ist noch TODO.
         *
         * - Gelöschte Entities/Memberships werden noch nicht aus IntermediateDB entfernt.
         *   Ohne verlässliche Erfolgsprüfung wäre Cleanup verlustbehaftet.
         *
         * Annahmen/Entscheidungen, die bei Bedarf geändert werden können:
         * - Der OSM-Export-Tag bestimmt valid_until der aktuellen Daten.
         *
         * Probleme:
         * valid-Flag besagt bisher nur, dass das OSM-Element noch existiert und sich der OSM-Timestamp sich nicht verändert hat
         * unklar ist: hat sich das Objekt seitdem verändert, ohne dass die timestamp sich verändert hat?
         *
         * Die Annahme, dass die letzten Änderungen der OHDM-Datenbank beim letzten Import stattgefunden haben, ist falsch:
         * Externe User können auch Änderungen an der OHDM-Datenbank vornehmen. Ein Vergleich zw. Intermediate und OHDM wäre demnach noch notwendig,
         * um Änderungen seit dem letzten Import zu erkennen.
         *
         * Bei OSM-Dummy-Objects (OHDMImporter.getOSMDummyObject_OHDM_ID) können Änderungen auf ein gemeinsames Objekt
         * Auswirkungen auf andere Entitäten haben. Vor der Implementierung von Objektänderungen muss diese Zuordnung
         * berücksichtigt werden.
         * 
         * geoobject_content kann nicht aktualisiert werden: IntermediateDB enthält derzeit keine Informationen über die OSM-Content Daten
         * OHDMImporter.addContentAndURL() ist auskommentiert und unvollständig
         */

        }
        catch(SQLException se) {
            System.err.println("failure while executing sql statement: " + se.getMessage());

            System.err.println("SQL Inter/Update Queue:");
            System.err.println(sqlInterUpdate.getCurrentStatement());

            System.err.println("SQL OHDM Queue:");
            System.err.println(sqlOHDM.getCurrentStatement());
            throw se;
        }
    }

    private static void appendValidUntilUpdate(SQLStatementQueue sql, String ohdmSchema,
                                               String interSchema, String table,
                                               String updateDateString) {
        sql.append("UPDATE ");
        sql.append(DB.getFullTableName(ohdmSchema, OHDM_DB.TABLE_GEOOBJECT_GEOMETRY));
        sql.append(" AS gog SET valid_until = '");
        sql.append(updateDateString);
        sql.append("' FROM ");
        sql.append(DB.getFullTableName(interSchema, table));
        sql.append(" AS inter WHERE inter.valid = true ");
        sql.append("AND inter.ohdm_object_id = gog.id_geoobject_source ");
        sql.append("AND inter.ohdm_geom_id = gog.id_target ");
        sql.append("AND inter.ohdm_geom_type = gog.type_target");
    }
}
