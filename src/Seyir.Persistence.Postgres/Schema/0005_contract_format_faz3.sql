-- Seyir PostgreSQL şeması, sürüm 5 (contract): Faz 3 küme biçimi işareti. Şemayı değiştirmez; contract adımı olduğu
-- için ancak bütün canlı düğümler bu sürümü bildiğinde uygulanır ve uygulandıktan sonra eski sürüm düğümler açılmaz.
-- Kalıcı verisini eski düğümlerin yanlış okuyacağı özellikler (reset'in journal ataları, ilk turn gecikmesi alarmı)
-- bu adım uygulanana kadar kapalıdır. İdempotent.
INSERT INTO cluster_setting (name, value) VALUES ('cluster_format', '5') ON CONFLICT (name) DO NOTHING;
