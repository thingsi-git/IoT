import pandas as pd

# ============================================================
# RECIPE SLOT -> PHYSICAL SCADA SILO
# ============================================================


def slot_to_silo(slot_name: str):
    """
    Convert a SAP recipe slot into the physical SCADA silo name.

    2T examples:
        p1_b01       -> B01
        p2_b15       -> B15
        p4_a101_1    -> A101-1

        s1_sm101_1   -> SM101-1
        s2_m102_3    -> M102-3
        s3_main_hopp -> MAIN HOPP
        s5_a101_2    -> A101-2

    6T examples:
        p1_b10       -> B10
        p3_b28       -> B28

        s1_sm201_1   -> SM201-1
        s1_sm201_2   -> SM201-2
        s1_sm301_1   -> SM301-1
        s1_sm301_4   -> SM301-4

        s2_sm201_1   -> SM201-1
        s2_sm301_4   -> SM301-4

        s3_m202_1    -> M202-1
        s3_m202_4    -> M202-4

        s4_main_hopp -> MAIN HOPP

        s6_a101_2    -> A101-2
        s6_a101_3    -> A101-3
    """

    slot = str(slot_name).strip().lower()

    # --------------------------------------------------------
    # Remove recipe-stage prefix.
    #
    # Examples:
    #   p1_b10       -> b10
    #   s1_sm201_1   -> sm201_1
    #   s3_m202_1    -> m202_1
    # --------------------------------------------------------

    parts = slot.split("_", 1)

    if len(parts) != 2:
        return None

    physical = parts[1]

    # --------------------------------------------------------
    # Standard B bins
    #
    # b10 -> B10
    # b28 -> B28
    # --------------------------------------------------------

    if physical.startswith("b") and physical[1:].isdigit():
        return physical.upper()

    # --------------------------------------------------------
    # A101 bins
    #
    # a101_1 -> A101-1
    # a101_2 -> A101-2
    # a101_3 -> A101-3
    # a101_4 -> A101-4
    # --------------------------------------------------------

    if physical.startswith("a101_"):
        suffix = physical.replace("a101_", "", 1)

        if suffix:
            return f"A101-{suffix}"

    # --------------------------------------------------------
    # 2T SM101 bins
    #
    # sm101_1 -> SM101-1
    # --------------------------------------------------------

    if physical.startswith("sm101_"):
        suffix = physical.replace("sm101_", "", 1)

        if suffix:
            return f"SM101-{suffix}"

    # --------------------------------------------------------
    # 6T SM201 bins
    #
    # sm201_1 -> SM201-1
    # --------------------------------------------------------

    if physical.startswith("sm201_"):
        suffix = physical.replace("sm201_", "", 1)

        if suffix:
            return f"SM201-{suffix}"

    # --------------------------------------------------------
    # 6T SM301 bins
    #
    # sm301_1 -> SM301-1
    # --------------------------------------------------------

    if physical.startswith("sm301_"):
        suffix = physical.replace("sm301_", "", 1)

        if suffix:
            return f"SM301-{suffix}"

    # --------------------------------------------------------
    # 2T / 6T M202 bins
    #
    # m102_1 -> M102-1
    # m202_1 -> M202-1
    # --------------------------------------------------------

    if physical.startswith("m102_"):
        suffix = physical.replace("m102_", "", 1)

        if suffix:
            return f"M102-{suffix}"

    if physical.startswith("m202_"):
        suffix = physical.replace("m202_", "", 1)

        if suffix:
            return f"M202-{suffix}"

    # --------------------------------------------------------
    # Main hopper
    # --------------------------------------------------------

    if physical == "main_hopp":
        return "MAIN HOPP"

    return None


# ============================================================
# BUILD STAGE-AWARE RECIPE REQUIREMENTS
# ============================================================


def parse_recipe_requirements(recipe_json: dict, stage: str):
    """
    Build PLC validation requirements from the SAP recipe.

    Supported stages:

        PB
            Existing 2T PB stage.
            P1/P2/P3/P4.

        SB
            Existing 2T SB stage.
            S1/S2/S3/S5.

        PB6
            6T PB stage.
            P1/P2/P3/P4.

        SB6
            6T SB stage.
            S1/S2/S3/S4/S6.

    MAN/manual fields are intentionally ignored.

    DIR~ materials are recipe-driven and therefore excluded
    from PLC readiness validation.

    Virtual-bin routes are included as alternate physical silos.
    """

    stage = str(stage).upper().strip()

    # ========================================================
    # 2T
    # ========================================================

    if stage == "PB":

        allowed_prefixes = (
            "p1_",
            "p2_",
            "p3_",
            "p4_",
        )

    elif stage == "SB":

        allowed_prefixes = (
            "s1_",
            "s2_",
            "s3_",
            "s5_",
        )

    # ========================================================
    # 6T
    # ========================================================

    elif stage == "PB6":

        allowed_prefixes = (
            "p1_",
            "p2_",
            "p3_",
            "p4_",
        )

    elif stage == "SB6":

        allowed_prefixes = (
            "s1_",
            "s2_",
            "s3_",
            "s4_",
            "s6_",
        )

    else:

        raise ValueError(f"Unsupported recipe stage: {stage}")

    requirements = []

    # ========================================================
    # SCAN RECIPE MATERIAL DEFINITIONS
    # ========================================================

    for key, material in recipe_json.items():

        key_lower = str(key).lower()

        # ----------------------------------------------------
        # Only *_mat fields define actual recipe materials.
        # ----------------------------------------------------

        if not key_lower.endswith("_mat"):
            continue

        # ----------------------------------------------------
        # Only fields belonging to the requested stage.
        #
        # This automatically excludes:
        #   man1_mat
        #   man2_mat
        #   field_oil...
        # etc.
        # ----------------------------------------------------

        if not key_lower.startswith(allowed_prefixes):
            continue

        material = str(material or "").strip()

        if not material:
            continue

        # ----------------------------------------------------
        # Remove "_mat"
        #
        # Example:
        #   s1_sm201_1_mat
        #
        # becomes:
        #   s1_sm201_1
        # ----------------------------------------------------

        base_key = key_lower[:-4]

        main_silo = slot_to_silo(base_key)

        if not main_silo:
            continue

        qty_key = f"{base_key}_tot"
        matname2_key = f"{base_key}_matname2"
        virtual_key = f"{base_key}_virtual"

        # ====================================================
        # EXPECTED RECIPE QUANTITY
        # ====================================================

        try:

            expected_qty = float(
                recipe_json.get(
                    qty_key,
                    0,
                )
                or 0
            )

        except (TypeError, ValueError):

            expected_qty = 0.0

        # ====================================================
        # RECIPE-DRIVEN MATERIAL
        # ====================================================

        matname2 = str(
            recipe_json.get(
                matname2_key,
                "",
            )
            or ""
        )

        recipe_driven = "DIR~" in matname2.upper()

        # ====================================================
        # ACCEPTED PHYSICAL SILOS
        # ====================================================

        accepted_silos = {main_silo}

        # ====================================================
        # VIRTUAL / ALTERNATE SILOS
        #
        # Example 6T:
        #
        # s1_sm201_1_virtual:
        #
        # ~s1_sm201_2-SB22
        # ~s1_sm201_3-SB23
        # ~s1_sm201_4-SB24
        # ~s1_sm301_1-SB25
        # ...
        #
        # The recipe slot is converted into the physical
        # SCADA silo. The SAP code after "-" is not used
        # for PLC validation.
        # ====================================================

        virtual_value = str(
            recipe_json.get(
                virtual_key,
                "",
            )
            or ""
        )

        for entry in virtual_value.split("~"):

            entry = entry.strip()

            if not entry:
                continue

            # Example:
            #
            # s1_sm201_2-SB22
            #
            # Only the recipe slot before "-" is relevant.
            virtual_slot = entry.split("-", 1)[0].strip()

            virtual_silo = slot_to_silo(virtual_slot)

            if virtual_silo:

                accepted_silos.add(virtual_silo)

        # ====================================================
        # SAVE REQUIREMENT
        # ====================================================

        requirements.append(
            {
                "logical_key": base_key,
                "material": material,
                "expected_qty": expected_qty,
                "accepted_silos": sorted(accepted_silos),
                "recipe_driven": recipe_driven,
            }
        )

    return requirements


# ============================================================
# VALIDATE ONE PHYSICAL BATCH
# ============================================================


def evaluate_batch_against_recipe(batch_rows: pd.DataFrame, requirements: list, tolerance: float = 0.995,):
    """
    Validate one physical PLC batch against SAP recipe
    requirements.

    Rules:

    1. Only requirements supplied by the stage-aware recipe
       parser are considered.

    2. MAN/manual materials are excluded by the parser.

    3. Extra SCADA bins are allowed.

    4. Expected quantity comes from the SAP recipe.

    5. Actual quantity comes only from accepted physical
       SCADA silos.

    6. Virtual/alternate silos belonging to one logical
       requirement are summed.

    7. DIR~/recipe-driven requirements are excluded from
       PLC presence and quantity validation.

    8. A batch is quantity-complete when actual relevant
       PLC quantity >= 99.5% of expected relevant recipe
       quantity.
    """

    work = batch_rows.copy()

    # ========================================================
    # NORMALIZE SCADA SILO
    # ========================================================

    work["normalized_silo"] = work["silono"].astype(str).str.strip().str.upper()

    # ========================================================
    # NORMALIZE QUANTITY
    # ========================================================

    work["numeric_val"] = pd.to_numeric(
        work["val"],
        errors="coerce",
    ).fillna(0.0)

    # ========================================================
    # RESULT ACCUMULATORS
    # ========================================================

    missing_requirements = []

    expected_plc_qty = 0.0
    actual_plc_qty = 0.0

    plc_requirement_count = 0

    # ========================================================
    # VALIDATE EACH LOGICAL REQUIREMENT
    # ========================================================

    for requirement in requirements:

        # ====================================================
        # RECIPE-DRIVEN MATERIAL
        # ====================================================

        if requirement["recipe_driven"]:

            continue

        plc_requirement_count += 1

        # ====================================================
        # EXPECTED QUANTITY
        # ====================================================

        try:

            expected_qty = float(
                requirement.get(
                    "expected_qty",
                    0,
                )
                or 0
            )

        except (TypeError, ValueError):

            expected_qty = 0.0

        expected_plc_qty += expected_qty

        # ====================================================
        # ACCEPTED PHYSICAL SILOS
        # ====================================================

        accepted = {
            str(silo).strip().upper()
            for silo in requirement.get(
                "accepted_silos",
                [],
            )
            if silo is not None
        }

        # ====================================================
        # NO SILO MAPPING
        # ====================================================

        if not accepted:

            missing_requirements.append(
                {
                    "logical_key": requirement.get("logical_key"),
                    "material": requirement.get("material"),
                    "accepted_silos": [],
                }
            )

            continue

        # ====================================================
        # FIND ACTUAL SCADA ROWS
        # ====================================================

        matched_rows = work[work["normalized_silo"].isin(accepted)]

        # ====================================================
        # REQUIRED MATERIAL NOT FOUND
        # ====================================================

        if matched_rows.empty:

            missing_requirements.append(
                {
                    "logical_key": requirement.get("logical_key"),
                    "material": requirement.get("material"),
                    "accepted_silos": sorted(accepted),
                }
            )

            continue

        # ====================================================
        # ACTUAL QUANTITY
        #
        # Important:
        #
        # If one recipe requirement can be routed through
        # multiple physical silos, all matching quantities
        # are summed.
        #
        # Example 6T:
        #
        # S1 logical requirement:
        #
        # SM201-1 = 2332.5
        # SM201-2 = 0
        # SM201-3 = 0
        # SM201-4 = 0
        # SM301-1 = 0
        # ...
        #
        # Actual S1 = sum(all accepted routes)
        # ====================================================

        requirement_actual_qty = float(matched_rows["numeric_val"].sum())

        actual_plc_qty += requirement_actual_qty

    # ========================================================
    # MATERIAL COMPLETENESS
    # ========================================================

    materials_complete = len(missing_requirements) == 0

    # ========================================================
    # QUANTITY COMPLETENESS
    # ========================================================

    if expected_plc_qty > 0:

        qty_threshold = expected_plc_qty * tolerance

        quantity_complete = actual_plc_qty >= qty_threshold

    else:

        qty_threshold = 0.0

        quantity_complete = True

    # ========================================================
    # RETURN VALIDATION
    # ========================================================

    return {
        "plc_requirement_count": plc_requirement_count,
        "missing_requirements": missing_requirements,
        "materials_complete": materials_complete,
        "expected_plc_qty": round(
            expected_plc_qty,
            6,
        ),
        "actual_plc_qty": round(
            actual_plc_qty,
            6,
        ),
        "qty_threshold": round(
            qty_threshold,
            6,
        ),
        "quantity_complete": quantity_complete,
    }
