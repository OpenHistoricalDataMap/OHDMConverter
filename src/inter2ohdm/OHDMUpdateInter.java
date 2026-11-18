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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                                   setup.. reset all flags                                                  //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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

            // Status: intermediate flags reset; update database unchanged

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
            marked indirectly below and the deleted entities are removed later.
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

            // Status: deleted entities marked in intermediate database, update-db unchanged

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

            // Status: unchanged entries removed from update database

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
            sqlInterUpdate.append(".nodes as new where old.osm_id = new.osm_id AND (old.longitude != new.longitude OR old.latitude != new.latitude))");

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
            sqlInterUpdate.append(" where (n.deleted OR n.");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(") AND n.osm_id = wn.node_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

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
            sqlInterUpdate.append(" where (n.deleted OR n.");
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
            sqlInterUpdate.append(".ways as new where old.osm_id = new.osm_id AND old.node_ids != new.node_ids)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // mark indirectly changed relations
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
            sqlInterUpdate.append(" where (w.deleted OR w.");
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
            sqlInterUpdate.append(".relations as new where old.osm_id = new.osm_id AND old.member_ids != new.member_ids)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // mark indirectly changed relations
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
            sqlInterUpdate.append(" where (r.deleted OR r.");
            sqlInterUpdate.append(OHDMUpdateInter.GEOMETRY_CHANGED_TAG);
            sqlInterUpdate.append(") AND r.osm_id = rm.member_rel_id)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: geometries changed directly or indirectly marked; update database unchanged


////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                       remove entities which are marked as deleted                                          //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

            ////////////// remove deleted nodes now

            // remove nodes from waynodes
            System.out.print("delete lines from waynodes table with removed nodes");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes where node_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes where deleted = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // remove nodes from relationsmember
            System.out.print("delete lines from relationmember table with removed nodes");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember where node_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes where deleted = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // now remove deleted nodes from nodes
            System.out.print("delete nodes from nodes table");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".nodes where deleted = true");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            //////////////////// remove deleted ways now

            // remove ways from waynodes
            System.out.print("delete lines from waynodes table with removed ways");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".waynodes where way_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways where deleted = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // remove ways from relationsmember
            System.out.print("delete lines from relationmember table with removed ways");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember where way_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways where deleted = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // now remove deleted ways
            System.out.print("delete ways from ways table");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".ways where deleted = true");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            //////////////// remove deleted relations now

            // remove deleted relations from relationmember
            System.out.print("delete lines from relationmember table with removed relations");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relationmember where member_rel_id IN (");
            sqlInterUpdate.append("select ");
            sqlInterUpdate.append("osm_id from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations where deleted = true)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // now remove deleted relations
            System.out.print("delete relations from relations table");
            sqlInterUpdate.append("delete from ");
            sqlInterUpdate.append(interSchema);
            sqlInterUpdate.append(".relations where deleted = true");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: deleted entries and dependent membership rows removed; update database unchanged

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
            sqlInterUpdate.append(".nodes as new where old.osm_id = new.osm_id AND old.serializedtags != new.serializedtags)");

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
            sqlInterUpdate.append(".ways as new where old.osm_id = new.osm_id AND old.serializedtags != new.serializedtags)");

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
            sqlInterUpdate.append(".relations as new where old.osm_id = new.osm_id AND old.serializedtags != new.serializedtags)");

            sqlInterUpdate.forceExecute();
            System.out.println("...ok");

            // Status: changed objects marked in intermediate database; update database unchanged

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

            // Status: update entries are marked new or non-new; intermediate change flags remain set

            /*
             * Situation: Intermediate DB is tagged.
             * valid: entity hasn't changed (regarding timestamp)
             * geometry changed - geometry was directly or indirectly changed (and so id list in ways and relations)
             * object changed and so serializedAttributes
             *
             * update db
             * contains entries which are
             * changed since last update or
             * new
             */

            // update intermediate entries with changed objects

            /*
             * TODO: copy changed object attributes from the update database into the intermediate database for nodes, ways and relations.
             *
             * ways:
            UPDATE
                interSchema.ways AS iw
            SET
                serializedtags = uw.serializedtags,
                classcode = uw.classcode,
                otherclasscodes = uw.otherclasscodes,
                tstamp = uw.tstamp
            FROM
                updateSchema.ways AS uw
            WHERE
                iw.osm_id = uw.osm_id
                AND iw.object_changed = true;

            TODO: add the equivalent updates for nodes and relations.
             */

            // copy new id lists to intermediate entities with changed geometry
            /*
            TODO: update geometry-dependent IDs and timestamps from the update
            database for entries marked with geom_changed = true.

            ways:
            UPDATE
                interSchema.ways AS iw
            SET
                node_ids = uw.node_ids,
                tstamp = uw.tstamp
            FROM
                updateSchema.ways AS uw
            WHERE
                iw.osm_id = uw.osm_id
                AND iw.geom_changed = true;

            nodes:
            UPDATE
                interSchema.nodes AS inodes
            SET
                longitude = unodes.longitude,
                latitude = unodes.latitude,
                tstamp = unodes.tstamp
            FROM
                updateSchema.nodes AS unodes
            WHERE
                inodes.osm_id = unodes.osm_id
                AND inodes.geom_changed = true;

            TODO: add the equivalent update for relations.
            */

        // TODO: copy all related waynodes and relationmember rows for changed/new entities.
            // TODO: suppress duplicate imports before writing to OHDM.

            /*
            The intermediate database is tagged as follows:
            valid: unchanged since the previous import (matching timestamp)
            geom_changed: geometry was directly or indirectly changed
            object_changed: serialized tags or class information changed

            The update database contains changed and new entries.
            */

        /*
            TODO: Step 2 - extend validity in OHDM for entities that are unchanged
            in both object and geometry. The final validity date is the update date.
        */

////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         import changes into OHDM                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        /*
            Note: An initial import sets the validity end column to a default value.
            TODO: set that default validity end value to the update date.
        */

        /*
           Situation: the intermediate and update databases are now classified.
           Entries marked as object_new in the update database are imported as new.

           object_changed imports or updates the OHDM object and object-geometry link.
           geom_changed imports or updates the geometry and object-geometry link.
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
