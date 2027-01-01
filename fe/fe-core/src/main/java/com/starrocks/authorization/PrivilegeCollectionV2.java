// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.


package com.starrocks.authorization;

import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class PrivilegeCollectionV2 implements GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(PrivilegeCollectionV2.class);
    private static final int MAX_LOGGED_INVALID_ENTRIES = 10;

    @SerializedName("m2")
    protected Map<ObjectType, List<PrivilegeEntry>> typeToPrivilegeEntryList = new HashMap<>();

    /**
     * Remove invalid {@link ForwardCompatiblePEntryObject} after deserialization.
     * @throws IOException
     */
    @Override
    public void gsonPostProcess() throws IOException {
        Iterator<Map.Entry<ObjectType, List<PrivilegeEntry>>> mapIter = typeToPrivilegeEntryList.entrySet().iterator();
        while (mapIter.hasNext()) {
            Map.Entry<ObjectType, List<PrivilegeEntry>> entry = mapIter.next();
            List<PrivilegeEntry> pEntryList = entry.getValue();
            pEntryList.removeIf(privilegeEntry -> privilegeEntry.getObject() instanceof ForwardCompatiblePEntryObject);
            if (pEntryList.isEmpty()) {
                mapIter.remove();
            } else {
                Collections.sort(pEntryList);
            }
        }
    }

    private boolean objectMatch(PEntryObject entryObject, PEntryObject other) {
        if (entryObject == null) {
            return other == null;
        } else {
            return entryObject.match(other);
        }
    }

    /**
     * find exact matching entry: object + isGrant
     */
    private PrivilegeEntry findEntry(List<PrivilegeEntry> privilegeEntryList, PEntryObject object, boolean withGrantOption) {
        if (object == null) {
            for (PrivilegeEntry privilegeEntry : privilegeEntryList) {
                if (privilegeEntry.object == null && withGrantOption == privilegeEntry.withGrantOption) {
                    return privilegeEntry;
                }
            }
        } else {
            for (PrivilegeEntry privilegeEntry : privilegeEntryList) {
                if (object.equals(privilegeEntry.object) && withGrantOption == privilegeEntry.withGrantOption) {
                    return privilegeEntry;
                }
            }
        }
        return null;
    }

    /**
     * add action to current entry or create a new one if not exists.
     */
    private void addAction(
            List<PrivilegeEntry> privilegeEntryList,
            PrivilegeEntry entry,
            ActionSet actionSet,
            PEntryObject object,
            boolean isGrant) {
        if (entry == null) {
            privilegeEntryList.add(new PrivilegeEntry(actionSet, object, isGrant));
            Collections.sort(privilegeEntryList);
        } else {
            entry.actionSet.add(actionSet);
        }
    }

    /**
     * remove action from a certain entry or even the whole entry if no other action left.
     */
    private void removeAction(List<PrivilegeEntry> privilegeEntryList, PrivilegeEntry entry, ActionSet actionSet) {
        entry.actionSet.remove(actionSet);
        if (entry.actionSet.isEmpty()) {
            privilegeEntryList.remove(entry);
        }
    }

    public void grant(ObjectType objectType, List<PrivilegeType> privilegeTypes, List<PEntryObject> objects, boolean isGrant)
            throws PrivilegeException {
        typeToPrivilegeEntryList.computeIfAbsent(objectType, k -> new ArrayList<>());
        List<PrivilegeEntry> privilegeEntryList = typeToPrivilegeEntryList.get(objectType);
        for (PEntryObject object : objects) {
            grantObjectToList(new ActionSet(privilegeTypes), object, isGrant, privilegeEntryList);
        }
    }

    private void grantObjectToList(
            ActionSet actionSet, PEntryObject object, boolean isGrant, List<PrivilegeEntry> privilegeEntryList) {
        PrivilegeEntry entry = findEntry(privilegeEntryList, object, isGrant);
        PrivilegeEntry oppositeEntry = findEntry(privilegeEntryList, object, !isGrant);
        if (oppositeEntry == null) {
            // intend to grant with grant option, and there's no matching entry that grant without grant option
            // or intend to grant without grant option, and there's no matching entry that grant with grant option
            // either way it's simpler
            addAction(privilegeEntryList, entry, actionSet, object, isGrant);
        } else {
            if (isGrant) {
                // intend to grant with grant option, and there's already an entry that grant without grant option
                // we should remove the entry and create a new one or added to the matching one
                removeAction(privilegeEntryList, oppositeEntry, actionSet);
                addAction(privilegeEntryList, entry, actionSet, object, true);
            } else {
                // intend to grant without grant option, and there's already an entry that grant with grant option
                // we should check for each action, for those that's not in the existing entry
                // we should create a new entry or add to the matching one
                ActionSet remaining = oppositeEntry.actionSet.difference(actionSet);
                if (!remaining.isEmpty()) {
                    addAction(privilegeEntryList, entry, remaining, object, false);
                }
            }
        }
    }

    public void revoke(ObjectType objectType, List<PrivilegeType> privilegeTypes, List<PEntryObject> objects)
            throws PrivilegeException {
        List<PrivilegeEntry> privilegeEntryList = typeToPrivilegeEntryList.get(objectType);
        if (privilegeEntryList == null) {
            LOG.debug("revoke a non-existence type {}", objectType);
            return;
        }
        for (PEntryObject object : objects) {
            PrivilegeEntry entry = findEntry(privilegeEntryList, object, false);
            if (entry != null) {
                removeAction(privilegeEntryList, entry, new ActionSet(privilegeTypes));
            }
            // some actions may with grant option
            PrivilegeEntry entryWithGrantOption = findEntry(privilegeEntryList, object, true);
            if (entryWithGrantOption != null) {
                // 1. intend to revoke with grant option but already grant object without grant option
                // 2. intend to revoke without grant option but already grant object with grant option
                // either way, we should remove the action here
                removeAction(privilegeEntryList, entryWithGrantOption, new ActionSet(privilegeTypes));
            }

            if (entry == null && entryWithGrantOption == null) {
                String msg = object.isFuzzyMatching() ? object.toString() : objectType.name() + " " + object;
                throw new PrivilegeException("There is no such grant defined on " + msg);
            }
        }
        if (privilegeEntryList.isEmpty()) {
            typeToPrivilegeEntryList.remove(objectType);
        }
    }

    public boolean check(ObjectType objectType, PrivilegeType want, PEntryObject object) {
        List<PrivilegeEntry> privilegeEntryList = typeToPrivilegeEntryList.get(objectType);
        if (privilegeEntryList == null) {
            return false;
        }
        for (PrivilegeEntry privilegeEntry : privilegeEntryList) {
            if (objectMatch(object, privilegeEntry.object) && privilegeEntry.actionSet.contains(want)) {
                return true;
            }
            // still looking for the next entry, maybe object match but with/without grant option
        }
        return false;
    }

    private boolean searchObject(ObjectType objectType, PEntryObject object, PrivilegeType want) {
        List<PrivilegeEntry> privilegeEntryList = typeToPrivilegeEntryList.get(objectType);
        if (privilegeEntryList == null) {
            return false;
        }
        for (PrivilegeEntry privilegeEntry : privilegeEntryList) {
            // 1. objectMatch(object, privilegeEntry.object):
            //    checking if db1.table1 exists for a user that's granted with `ALL tables in db1` will return true
            // 2. objectMatch(privilegeEntry.object, object):
            //    checking if any table in db1 exists for a user that's granted with `db1.table1` will return true
            if (objectMatch(object, privilegeEntry.object) || objectMatch(privilegeEntry.object, object)) {
                if (want == null || privilegeEntry.actionSet.contains(want)) {
                    return true;
                }
            }
        }
        return false;
    }

    public boolean searchAnyActionOnObject(ObjectType objectType, PEntryObject object) {
        return searchObject(objectType, object, null);
    }

    public boolean searchActionOnObject(ObjectType objectType, PEntryObject object, PrivilegeType want) {
        return searchObject(objectType, object, want);
    }

    public boolean allowGrant(ObjectType objectType, List<PrivilegeType> wantSet, List<PEntryObject> objects) {
        List<PrivilegeEntry> privilegeEntryList = typeToPrivilegeEntryList.get(objectType);
        if (privilegeEntryList == null) {
            return false;
        }

        List<PEntryObject> unCheckedObjects = new ArrayList<>(objects);
        for (PrivilegeEntry privilegeEntry : privilegeEntryList) {
            Iterator<PEntryObject> iterator = unCheckedObjects.iterator();
            while (iterator.hasNext()) {
                PEntryObject object = iterator.next();
                if (privilegeEntry.withGrantOption && objectMatch(object, privilegeEntry.object)) {
                    if (privilegeEntry.actionSet.contains(new ActionSet(wantSet))) {
                        iterator.remove();
                        if (unCheckedObjects.isEmpty()) {
                            // all objects are verified
                            return true;
                        }
                    } else {
                        if (!privilegeEntry.object.isFuzzyMatching()) {
                            return false;
                        }
                    }
                }
            } // for object in unChecked objects
        } // for entry in privilegeEntryList

        return false; // cannot find all or some of the object in collection
    }

    public void removeInvalidObject() {
        Iterator<Map.Entry<ObjectType, List<PrivilegeEntry>>> listIter = typeToPrivilegeEntryList.entrySet().iterator();
        while (listIter.hasNext()) {
            Map.Entry<ObjectType, List<PrivilegeEntry>> typeEntry = listIter.next();
            List<PrivilegeEntry> list = typeEntry.getValue();
            List<PrivilegeEntry> samples = new ArrayList<>();
            int sizeBefore = list.size();
            // Remove in one pass and keep the sorted order. Removal through an iterator moves the tail each time.
            list.removeIf(entry -> {
                if (entry.object == null || entry.object.validateForCleanup()) {
                    return false;
                }
                if (samples.size() < MAX_LOGGED_INVALID_ENTRIES) {
                    samples.add(entry);
                }
                return true;
            });
            int removed = sizeBefore - list.size();
            if (removed > 0) {
                LOG.info("removed {} invalid {} privilege entries, first {}: {}",
                        removed, typeEntry.getKey(), samples.size(), GsonUtils.GSON.toJson(samples));
            }
            if (list.isEmpty()) {
                listIter.remove();
            }
        }
    }

    public void merge(PrivilegeCollectionV2 other) {
        for (Map.Entry<ObjectType, List<PrivilegeEntry>> typeEntry : other.typeToPrivilegeEntryList.entrySet()) {
            ObjectType typeId = typeEntry.getKey();
            ArrayList<PrivilegeEntry> otherList = (ArrayList<PrivilegeEntry>) typeEntry.getValue();
            if (!typeToPrivilegeEntryList.containsKey(typeId)) {
                // deep copy here
                List<PrivilegeEntry> clonedList = new ArrayList<>();
                for (PrivilegeEntry entry : otherList) {
                    clonedList.add(new PrivilegeEntry(entry));
                }
                typeToPrivilegeEntryList.put(typeId, clonedList);
            } else {
                List<PrivilegeEntry> typeList = typeToPrivilegeEntryList.get(typeId);
                for (PrivilegeEntry entry : otherList) {
                    //deep copy here
                    ActionSet actionSetClone = new ActionSet(entry.actionSet);
                    grantObjectToList(actionSetClone, entry.object, entry.withGrantOption, typeList);
                } // for privilege entry in other.list
            }
        } // for typeId, privilegeEntryList in other
    }

    public boolean isEmpty() {
        return typeToPrivilegeEntryList.isEmpty();
    }

    public Map<ObjectType, List<PrivilegeEntry>> getTypeToPrivilegeEntryList() {
        return typeToPrivilegeEntryList;
    }

    public Map<ObjectType, List<PrivilegeEntry>> cloneTypeToPrivilegeEntryList() {
        Map<ObjectType, List<PrivilegeEntry>> clonedMap = new HashMap<>();
        for (Map.Entry<ObjectType, List<PrivilegeEntry>> entry : typeToPrivilegeEntryList.entrySet()) {
            List<PrivilegeEntry> clonedList = new ArrayList<>(entry.getValue().size());
            for (PrivilegeEntry pEntry : entry.getValue()) {
                clonedList.add(new PrivilegeEntry(pEntry));
            }
            clonedMap.put(entry.getKey(), clonedList);
        }
        return clonedMap;
    }
}
