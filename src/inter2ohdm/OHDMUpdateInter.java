package inter2ohdm;

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;

import util.Parameter;
import util.SQLStatementQueue;

/**
 * Created by thsc on 01.07.2017.
 * This class performs the update process.
 * It's assumed that two intermediate databases exists.
 * One contains a previous import (called old). The
 * other one contains a new import (called new).
 * At the end, all new and changed entities are moved
 * into old intermediate an updates and inserts are
 * triggered on OHDM database
 *
 */
public class OHDMUpdateInter {
    private static final String GEOMETRY_CHANGED_TAG = "geom_changed";
    private static final String OBJECT_CHANGED_TAG = "object_changed";
    private static final String OBJECT_NEW_TAG = "object_new";
    private static DateFormat dateFormat;

    public static void main(String args[]) throws IOException, SQLException {

        if(args.length < 3 || args.length > 4) {
            System.err.println("parameter required: " +
                    "intermediate, " +
                    "update_intermediate, " +
                    "ohdm, " +
                    "update-date-string (yyyy-mm-dd)");
            System.exit(0);
        }

        String interDBParameterFile = args[0];
        String updateDBParameterFile = args[1];
        String ohdmParameterFile = args[2];

        String updateDateString = null;
        SimpleDateFormat simpleDateFormat = new SimpleDateFormat("YYY-MM-dd");

        if(args.length == 3) {
            // use now as date
            updateDateString = simpleDateFormat.format(new Date());
        } else { // got a date string - test it
            try {
                // test
                simpleDateFormat.parse(args[3]);
            } catch (ParseException e) {
                System.err.println("wrong date format: " + args[3]);
                System.err.println("parameter required: " +
                        "intermediate, " +
                        "update_intermediate, " +
                        "ohdm" +
                        "update-date-string (yyyy-mm-dd)");
                System.exit(0);
            }

            // passed test - string is ok
            updateDateString = args[3];
        }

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
            System.exit(0);

        }

        SQLStatementQueue sqlInterUpdate = new SQLStatementQueue(interDBParameters);

        SQLStatementQueue sqlOHDM = new SQLStatementQueue(ohdmParameter);

        String interSchema = interDBParameters.getSchema();
        String updateSchema = updateDBParameters.getSchema();
        String ohdmSchema = ohdmParameter.getSchema();

        try {
            // Start update process in intermediate

            // Add tombstone flags to existing membership tables. New schemas already have these columns.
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

            // Entity flags are recalculated for this snapshot; membership tombstones persist until OHDM closure.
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
            sqlInterUpdate.append(" = false");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: entity flags reset; retained membership tombstones remain deleted; update database unchanged.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                                 mark tags as still valid in intermediate                                   //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        /*
        Mark unchanged entities as valid in the old intermediate database.
        Unchanged means: the osm_id exists in both databases and the timestamp is identical.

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
            Find entities which exist in the old intermediate tables but not in the
            update tables. Mark them as deleted; related ways and relations are
            marked indirectly below. Keep the old rows and memberships for the later OHDM step.
            */

            // NODES
            /*
            update interSchema.nodes set deleted = true
            where osm_id not in (
                select osm_id from updateSchema.nodes
            );
            */
            System.out.print("mark deleted nodes as deleted in intermediate");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes set deleted = true where ");
            sqlInterUpdate.append("osm_id NOT IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // WAYS
            System.out.print("mark deleted ways as deleted in intermediate");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways set deleted = true where ");
            sqlInterUpdate.append("osm_id NOT IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // RELATIONS
            System.out.print("mark deleted relations as deleted in intermediate");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations set deleted = true where ");
            sqlInterUpdate.append("osm_id NOT IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: deleted entities are marked but retained in intermediate with their old OHDM IDs and memberships.
            // The update database is unchanged.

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

            // mark indirectly changed relations as result of related relations
            System.out.print("mark geometry change in relations as result of geometry change (or deletion) of related relation. Flag: " + OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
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
            sqlInterUpdate.append(".relations) as r,");
            sqlInterUpdate.append("(select  relation_id, member_rel_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember) as rm");
            sqlInterUpdate.append(" where rm.deleted = false AND (r.deleted OR r.");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(") AND r.osm_id = rm.member_rel_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: geometries changed directly or indirectly marked; deleted entities and old memberships
            // still remain in intermediate; update database unchanged.


////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                 retain deleted entities and tombstone their memberships                                    //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            // Keep deleted parent rows and their OHDM IDs until the OHDM history links have been closed.
            // The member tables have no entity parent flag, so mark affected membership rows individually.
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

            // Status: deleted entities and affected memberships remain in intermediate as tombstones
            // for the later OHDM step; only their deleted flags changed. Update database is unchanged.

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
//                       extend validity of unchanged entities in ohdm                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            /**
             * Hints:
             * OHDM object IDs start with 0 (dummy object for unnamed entities).
             * ohdm geometry ids start with 1
             * ohdm_geom_type: 0 marks relation, 1 point, 2 way, 3 polygon
             *
             *
             * Idea:
             Nodes, ways and relations are sources for objects and geometries in OHDM.
             The object_geom table in OHDM links both sides.
             Those links remain valid if both sides are valid, regardless of their source.
             Thus, two independent data streams are needed: one for valid object IDs
             and another for valid geometry ID/type pairs.

             All matching pairs are to be updated with an extended validity date.

             Here it is: TODO: activate that code.

             update ohdmSchema.geoobject_geometry set valid_until = '<update-date>'
             where id IN
             (select gg.id from
             (SELECT ohdm_object_id FROM interSchema.nodes
              where valid = true or object_changed = false
             UNION
             SELECT ohdm_object_id FROM interSchema.ways
              where valid = true or object_changed = false
             UNION
             SELECT ohdm_object_id FROM interSchema.relations
              where valid = true or object_changed = false
             ) as o,

             (SELECT ohdm_geom_id, ohdm_geom_type FROM interSchema.nodes
             where (valid = true or geom_changed = false)
               and ohdm_geom_id >= 1 and ohdm_geom_type >= 1
             UNION
             SELECT ohdm_geom_id, ohdm_geom_type FROM interSchema.ways
             where (valid = true or geom_changed = false)
               and ohdm_geom_id >= 1 and ohdm_geom_type >= 1
             UNION
             SELECT ohdm_geom_id, ohdm_geom_type FROM interSchema.relations
             where (valid = true or geom_changed = false)
               and ohdm_geom_id >= 1 and ohdm_geom_type >= 1) as g,

             (SELECT id, id_target, id_geoobject_source, type_target from
             ohdmSchema.geoobject_geometry) as gg

             where gg.id_geoobject_source = o.ohdm_object_id
             AND gg.id_target = g.ohdm_geom_id AND gg.type_target = ohdm_geom_type)

             *
             *
             *
             */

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

            // Existing, unchanged or changed entities are not new; reset object_new only for those entries.
            /*
            update updateSchema.nodes set object_new = false
            where osm_id in (
                select osm_id
                from interSchema.nodes
                where valid or object_changed or geom_changed
            );
            */

            // Nodes
            System.out.print("set new flag to false for valid or changed but not new nodes");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".nodes set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false where osm_id IN (select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes where valid OR ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" OR ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(")");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Ways
            System.out.print("set new flag to false for valid or changed but not new ways");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false where osm_id IN (select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways where valid OR ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" OR ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(")");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Relations
            System.out.print("set new flag to false for valid or changed but not new relations");
            sqlInterUpdate.append("update ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations set ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_NEW_TAG);
            sqlInterUpdate.append(" = false where osm_id IN (select osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations where valid OR ");
            sqlInterUpdate.append(OHDMUpdateInter.OBJECT_CHANGED_TAG);
            sqlInterUpdate.append(" OR ");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(")");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: update entries are marked new or non-new; intermediate change flags and deleted
            // entity tombstones remain set.

            /*
             * Situation: Intermediate DB is tagged.
             * valid: entity hasn't changed (regarding timestamp)
             * geometry changed - geometry was directly or indirectly changed (and so id list in ways and relations)
             * object changed and so serializedAttributes
             *
             * update db
             * contains entries which are
             * changed since last update or new
             */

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

            // Retain old memberships for version closure; insert the current member list as active rows.
            System.out.print("mark old waynode memberships as deleted");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes AS old SET deleted = true WHERE old.deleted = false AND old.way_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways)");
            sqlInterUpdate.forceExecute();

            // Insert changed and new entries from update.waynodes as active memberships.
            sqlInterUpdate.append("INSERT INTO ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes (way_id, node_id, deleted) SELECT source.way_id, source.node_id, false FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".waynodes AS source INNER JOIN ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".ways AS changed ON changed.osm_id = source.way_id");
            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Retain prior relation memberships for OHDM closure; append current members as active rows.
            System.out.print("mark old relation-member links as deleted");
            sqlInterUpdate.append("UPDATE ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember AS old SET deleted = true WHERE old.deleted = false AND old.relation_id IN (SELECT osm_id FROM ");
            sqlInterUpdate.append(updateSchema);
            sqlInterUpdate.append(".relations)");
            sqlInterUpdate.forceExecute();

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
            System.out.println("...ok; old rows are tombstoned and current rows are active");

            /*
            The intermediate database keeps unchanged/current rows and deleted tombstones:
            valid: unchanged since the previous import (matching timestamp)
            geom_changed: geometry was directly or indirectly changed
            object_changed: serialized tags or class information changed
            deleted: entity or membership is absent from the current OSM snapshot

            The update database contains changed and new entries. Tombstones in intermediate remain
            available until the later OHDM step closes their historical links.
            */

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         import changes into OHDM                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        /*
         * Geplanter Ablauf für den Import von Intermediate/Update nach OHDM
         *
         * 1. Stichtag festlegen: updateDateString wird zu Beginn des Prozesses einmal ermittelt
         *    oder explizit per Kommandozeilenargument vorgegeben.
         *    Das heißt ein mehrwöchiger Lauf verwendet für alle Datensätze denselben Stichtag.
         *
         * 2. Alte Daten bis zum OHDM-Abschluss erhalten: Gelöschte Nodes, Ways und Relations bleiben
         *    mit deleted=true in den Entity-Tabellen stehen. Betroffene waynodes-/relationmember-Zeilen
         *    werden ebenfalls mit deleted=true markiert; bei geänderten Mitgliedschaften bleiben die alten
         *    Zeilen als Tombstones erhalten und die aktuelle Mitgliedschaft wird zusätzlich aktiv eingefügt.
         *    Grund: OHDM speichert keine OSM-IDs. Würden die alten Intermediate-Zeilen oder Mitgliedschaften
         *    vor dem Schließen ihrer OHDM-Links entfernt/überschrieben, fehlten die alten OHDM-IDs und
         *    Mitgliedsreferenzen zur Zuordnung. Die alten Verweise bleiben in Intermediate, bis OHDM sie verarbeitet hat.
         *
         * 3. OSM-Provenienz sicherstellen: OHDM-Verknüpfungen müssen ihrer OSM-Entität zugeordnet
         *    werden können. Dafür wird eine Zuordnung (OSM-Typ/-ID -> geoobject_geometry-Zeile)
         *    verwendet und für vorhandene Daten soweit möglich aus den erhaltenen Intermediate-Zeilen aufgebaut.
         *    Grund: geoobject_geometry speichert OHDM-Objekt-/Geometrie-IDs, aber keine OSM-Typ-/ID.
         *    Der bestehende OSM-Import vergibt für akzeptierte Entitäten ohne Namen die gemeinsame
         *    Dummy-ID 0 (geoobject 0 wird in OHDM_DB angelegt). Damit können z.B. Relationslinks
         *    verschiedener OSM-Relationen dieselbe Quell-ID tragen. Ein Schließen nur anhand dieser
         *    ID könnte also auch Links einer unveränderten Relation beenden; ohne Zuordnung ließen sich
         *    geänderte oder gelöschte Relationslinks umgekehrt nicht gezielt schließen.
         *
         * 4. Unveränderte Entitäten verlängern: Für als valid markierte Entitäten die passende,
         *    weiterhin gültige geoobject_geometry-Verknüpfung bis zum offenen Enddatum verlängern.
         *    Dabei Objekt, Zieltyp/-ID, Klassifikation, Rolle und Provenienz berücksichtigen.
         *
         * 5. Neue Daten bereitstellen: Neue Nodes/Ways/Relations samt waynodes und relationmember
         *    aus Update in Intermediate übernehmen. Anschließend in Abhängigkeitsreihenfolge importieren:
         *    Nodes, dann Ways, dann Relations, damit Geometrien und Mitglieder verfügbar sind.
         *
         * 6. Geänderte Entitäten versionieren: Alte Verknüpfungen am Tag vor dem Stichtag schließen
         *    und neue Verknüpfungen ab dem Stichtag anlegen. Bei reiner Geometrieänderung bleibt
         *    die geoobject-ID erhalten und eine neue Geometrie wird angelegt. Bei Namens- oder
         *    Klassifikationswechsel entsteht eine neue geoobject-ID. Geänderte Relationsmitgliedschaften
         *    werden über die Provenienz-Zuordnung geschlossen und mit den aktuellen Mitgliedern neu angelegt.
         *
         * 7. Neue Entitäten ab dem Stichtag anlegen. Gelöschte Entitäten erhalten keine Folgeversion.
         *    Ihre letzte Verknüpfung wird am Vortag des Stichtags beendet. Erst nach erfolgreichem Schließen
         *    der OHDM-Links dürfen die deleted-Entity- und Membership-Tombstones aus Intermediate entfernt werden.
         *
         * Annahmen/Entscheidungen, die bei Bedarf geändert werden können:
         * - valid_until für aktuelle Daten ist der letzte gültige Kalendertag. Die alte Version einer Entität endet am Vortag,
         *   wenn die neue Version am Stichtag beginnt; so überschneiden sich die Versionen nicht.
         * - 9999-12-31 bedeutet „bis auf Weiteres gültig“ und ist das Enddatum neuer bzw. verlängerter
         *   aktueller Verknüpfungen.
         * - Der Update-Stichtag, nicht der einzelne OSM-timestamp, bestimmt valid_since der neuen Version.
         * - Das lokale OHDM-DDL ist maßgeblich; es legt Klassifikation, Tags und Rolle auf
         *   geoobject_geometry ab, auch wenn die Wiki-Beschreibung davon abweicht.
         * - Die vorhandenen Flags valid, object_changed, geom_changed, object_new und deleted gelten
         *   als Klassifikation für unverändert, geändert, neu und gelöscht.
         */

        }
        catch(SQLException se) {
            System.err.println("failure while executing sql statement: " + se.getMessage());

            System.err.println("SQL Inter/Update Queue:");
            System.err.println(sqlInterUpdate.getCurrentStatement());

            System.err.println("SQL OHDM Queue:");
            System.err.println(sqlOHDM.getCurrentStatement());
        }
    }
}
