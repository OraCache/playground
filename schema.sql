CREATE TABLE profiles (
    id integer PRIMARY KEY,
    name text NOT NULL,
    bio text NOT NULL DEFAULT '',
    version bigint NOT NULL DEFAULT 0
);

-- PostgreSQL delivers NOTIFY only after the transaction commits.
CREATE FUNCTION profile_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id IS DISTINCT FROM OLD.id THEN
        RAISE EXCEPTION 'profile id is immutable';
    END IF;
    NEW.version := OLD.version + 1;
    PERFORM pg_notify('profiles', NEW.id || ':' || NEW.version);
    RETURN NEW;
END $$;

CREATE TRIGGER notify_profile BEFORE UPDATE ON profiles
    FOR EACH ROW EXECUTE FUNCTION profile_changed();
